<?php

namespace Ephort\ResilientStorage\Replication;

use Closure;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidRcloneConfigurationException;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Ephort\ResilientStorage\Support\ReservedStoragePath;
use Illuminate\Contracts\Process\ProcessResult as ProcessResultContract;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Process\Exceptions\ProcessTimedOutException;
use Illuminate\Support\Facades\Process;
use JsonException;
use Symfony\Component\Process\Exception\ProcessSignaledException;
use Throwable;

final class RcloneReplicationExecutor implements ReplicationExecutor
{
    private readonly int $processTimeout;

    private readonly int $processIdleTimeout;

    private readonly FilesystemManager $filesystems;

    private readonly Closure $clock;

    public function __construct(
        private readonly RcloneConfigurationFactory $configurationFactory,
        ?int $processTimeout = null,
        ?int $processIdleTimeout = null,
        ?FilesystemManager $filesystems = null,
        ?Closure $clock = null,
    ) {
        $this->processTimeout = $processTimeout ?? (int) config('resilient-storage.timeouts.process', 300);
        $this->processIdleTimeout = $processIdleTimeout ?? (int) config('resilient-storage.timeouts.process_idle', 30);
        $this->filesystems = $filesystems ?? app(FilesystemManager::class);
        $this->clock = $clock ?? static fn (): float => microtime(true);

        if ($this->processTimeout < 1 || $this->processIdleTimeout < 1) {
            throw new InvalidRcloneConfigurationException('Rclone process and idle timeouts must be at least one second.');
        }

        $lockWait = max(0, (int) config('resilient-storage.locks.wait_seconds', 5));
        $standbyTimeout = max(1, (int) config('resilient-storage.standby.timeout', 5));

        if ($this->processTimeout + $lockWait + $standbyTimeout >= (int) config('resilient-storage.timeouts.job', 330)) {
            throw new InvalidRcloneConfigurationException('Rclone process timeout, object lock wait, and standby request timeout must be shorter than the queue job timeout.');
        }

        if ($this->processTimeout + $lockWait + $standbyTimeout >= (int) config('resilient-storage.locks.ttl_seconds', 420)) {
            throw new InvalidRcloneConfigurationException('Rclone process timeout, object lock wait, and standby request timeout must be shorter than the mutation lock TTL.');
        }
    }

    public function copyObject(
        string $sourceDisk,
        string $targetDisk,
        string $path,
        ReplicationIdentity $expectedIdentity,
    ): ReplicationResult {
        $source = $this->configurationFactory->forDisk($sourceDisk, 'source');
        $target = $this->configurationFactory->forDisk($targetDisk, 'target');
        $deadline = $this->deadline();
        $temporaryPath = '.resilient-storage/replication/'.hash(
            'sha256',
            $targetDisk."\0".$path."\0".$expectedIdentity->generation."\0".$expectedIdentity->checksum,
        );
        $cleanup = $this->deleteTemporaryObject($target, $temporaryPath, $deadline);
        if (! $cleanup->successful) {
            return $cleanup;
        }

        $sourceVerified = $this->verifyChecksum(
            remote: $source,
            path: $path,
            expectedChecksum: $expectedIdentity->checksum,
            label: 'Source',
            deadline: $deadline,
        );

        if (! $sourceVerified->successful) {
            return $sourceVerified;
        }

        $staged = $this->run(
            command: $this->copyCommand(
                source: $source->location($path),
                target: $target->location($temporaryPath),
                identity: $expectedIdentity,
                applyVisibility: false,
                visibilityStrategy: $target->visibilityStrategy,
            ),
            remotes: [$source, $target],
            successMessage: "Staged object generation {$expectedIdentity->generation}.",
            deadline: $deadline,
        );

        if (! $staged->successful) {
            $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

            return $staged;
        }

        $targetVerified = $this->verifyChecksum(
            remote: $target,
            path: $temporaryPath,
            expectedChecksum: $expectedIdentity->checksum,
            label: 'Staged target',
            deadline: $deadline,
        );

        if (! $targetVerified->successful) {
            $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

            return $targetVerified;
        }

        $promoted = $this->run(
            command: $this->copyCommand(
                source: $target->location($temporaryPath),
                target: $target->location($path),
                identity: $expectedIdentity,
                applyVisibility: true,
                visibilityStrategy: $target->visibilityStrategy,
            ),
            remotes: [$target],
            successMessage: "Copied object generation {$expectedIdentity->generation}.",
            deadline: $deadline,
        );

        if (! $promoted->successful) {
            $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

            return $promoted;
        }

        $finalChecksum = $this->verifyChecksum(
            remote: $target,
            path: $path,
            expectedChecksum: $expectedIdentity->checksum,
            label: 'Final target',
            deadline: $deadline,
        );

        if (! $finalChecksum->successful) {
            $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

            return $finalChecksum;
        }

        $finalIdentity = $this->inspectRemoteIdentity($target, $path, $deadline);
        $identityMatches = $finalIdentity->successful
            && $finalIdentity->exists
            && $finalIdentity->generation === $expectedIdentity->generation
            && $finalIdentity->checksum === $expectedIdentity->checksum
            && ($expectedIdentity->operationUuid === null
                || $finalIdentity->operationUuid === $expectedIdentity->operationUuid)
            && $this->attributesMatch($finalIdentity, $expectedIdentity);

        if ($identityMatches && $expectedIdentity->visibility !== null) {
            $visibility = $this->effectiveVisibility($target, $path, $deadline);

            if ($visibility instanceof ReplicationResult) {
                $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

                return $visibility;
            }

            $identityMatches = $visibility === $expectedIdentity->visibility;
        }

        if (! $identityMatches) {
            $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

            return $finalIdentity->successful
                ? ReplicationResult::failure('Final target identity verification failed.', retryable: false, cause: ProviderFailure::Permanent)
                : $this->identityFailure($finalIdentity, $target);
        }

        $cleaned = $this->deleteTemporaryObject($target, $temporaryPath, $deadline);

        return $cleaned->successful ? $promoted : $cleaned;
    }

    public function inspectObjectIdentity(string $disk, string $path): ObjectIdentityResult
    {
        $remote = $this->configurationFactory->forDisk($disk, 'inspect');

        return $this->inspectRemoteIdentity($remote, $path, $this->deadline());
    }

    private function inspectRemoteIdentity(
        RcloneRemoteConfiguration $remote,
        string $path,
        float $deadline,
    ): ObjectIdentityResult {
        $result = $this->execute([
            'rclone',
            'lsjson',
            $remote->location($path),
            '--stat',
            '--files-only',
            '--metadata',
            '--no-modtime',
        ], [$remote], $deadline);

        if ($result instanceof ReplicationResult) {
            return $result->cause === ProviderFailure::MissingObject
                ? ObjectIdentityResult::absent()
                : ObjectIdentityResult::failure(
                    message: $result->message,
                    retryable: $result->retryable,
                    exitCode: $result->exitCode,
                    unavailable: $result->unavailable,
                    cause: $result->cause,
                );
        }

        try {
            $item = json_decode($result->output(), true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return ObjectIdentityResult::failure('Rclone returned an invalid object identity response.');
        }

        // File-only stat returns JSON null for missing objects on S3 remotes.
        if ($item === null) {
            return ObjectIdentityResult::absent();
        }

        if (! is_array($item)) {
            return ObjectIdentityResult::failure('Rclone returned an invalid object identity response.');
        }

        $metadata = $this->normalizeMetadata(is_array($item['Metadata'] ?? null) ? $item['Metadata'] : []);
        $generation = $metadata['resilient-generation'] ?? null;

        return ObjectIdentityResult::found(
            operationUuid: is_string($metadata['resilient-operation-uuid'] ?? null)
                ? $metadata['resilient-operation-uuid']
                : null,
            generation: is_string($generation) && ctype_digit($generation) ? (int) $generation : null,
            checksum: is_string($metadata['resilient-checksum'] ?? null)
                && preg_match('/^[a-f0-9]{64}$/', $metadata['resilient-checksum']) === 1
                    ? $metadata['resilient-checksum']
                    : null,
            contentType: is_string($item['MimeType'] ?? null)
                ? strtolower(trim($item['MimeType']))
                : null,
            visibility: is_string($metadata['resilient-visibility'] ?? null)
                ? $metadata['resilient-visibility']
                : null,
            metadata: $metadata,
        );
    }

    private function identityFailure(ObjectIdentityResult $identity, RcloneRemoteConfiguration $remote): ReplicationResult
    {
        return ReplicationResult::failure(
            message: $identity->message,
            retryable: $identity->retryable,
            exitCode: $identity->exitCode,
            unavailable: $identity->unavailable,
            unavailableBackend: $identity->unavailable ? $remote->disk : null,
            affectedBackend: $remote->disk,
            cause: $identity->cause,
        );
    }

    private function attributesMatch(
        ObjectIdentityResult $actual,
        ReplicationIdentity $expected,
    ): bool {
        if ($expected->contentType !== null && $actual->contentType !== strtolower(trim($expected->contentType))) {
            return false;
        }

        if ($expected->visibility !== null && $actual->visibility !== $expected->visibility) {
            return false;
        }

        foreach ($this->normalizeMetadata($expected->metadata) as $key => $value) {
            if (str_starts_with($key, 'resilient-')) {
                continue;
            }

            if (($actual->metadata[$key] ?? null) !== $value) {
                return false;
            }
        }

        return true;
    }

    public function deleteObject(string $targetDisk, string $path, int $expectedGeneration): ReplicationResult
    {
        $target = $this->configurationFactory->forDisk($targetDisk, 'target');
        $deadline = $this->deadline();
        $identity = $this->inspectRemoteIdentity($target, $path, $deadline);

        if (! $identity->successful) {
            return $this->identityFailure($identity, $target);
        }

        if (! $identity->exists) {
            return ReplicationResult::success("Object generation {$expectedGeneration} was already absent.");
        }

        if ($identity->generation === null || $identity->generation > $expectedGeneration) {
            return ReplicationResult::failure(
                'Target object generation does not match the pending delete.',
                retryable: false,
            );
        }

        $result = $this->run(
            command: ['rclone', 'deletefile', $target->location($path)],
            remotes: [$target],
            successMessage: "Deleted object generation {$expectedGeneration}.",
            deadline: $deadline,
        );

        return $result->cause === ProviderFailure::MissingObject
            ? ReplicationResult::success("Object generation {$expectedGeneration} was already absent.")
            : $result;
    }

    public function verifyOneWay(string $sourceDisk, string $targetDisk, ReplicationScope $scope): ReplicationResult
    {
        $source = $this->configurationFactory->forDisk($sourceDisk, 'source');
        $target = $this->configurationFactory->forDisk($targetDisk, 'target');
        $deadline = $this->deadline();
        ReservedStoragePath::healthProbePrefix();
        $excludes = trim($scope->prefix, '/') === ''
            ? ['--exclude', '/'.ReservedStoragePath::ROOT.'/**']
            : [];

        $command = [
            'rclone',
            'check',
            $source->location($scope->prefix),
            $target->location($scope->prefix),
            '--download',
            ...$excludes,
        ];

        $content = $this->run(
            command: $command,
            remotes: [$source, $target],
            successMessage: 'One-way content verification passed.',
            deadline: $deadline,
        );

        if (! $content->successful) {
            return $content;
        }

        $sourceManifest = $this->metadataManifest($source, $scope, $excludes, $deadline);

        if ($sourceManifest instanceof ReplicationResult) {
            return $sourceManifest;
        }

        $targetManifest = $this->metadataManifest($target, $scope, $excludes, $deadline);

        if ($targetManifest instanceof ReplicationResult) {
            return $targetManifest;
        }

        if ($sourceManifest !== $targetManifest) {
            return ReplicationResult::failure(
                'One-way metadata verification found a mismatch.',
                retryable: false,
            );
        }

        return ReplicationResult::success('One-way content and metadata verification passed.');
    }

    /**
     * @param  list<string>  $command
     * @param  list<RcloneRemoteConfiguration>  $remotes
     */
    private function run(
        array $command,
        array $remotes,
        string $successMessage,
        ?float $deadline = null,
    ): ReplicationResult {
        $result = $this->execute($command, $remotes, $deadline ?? $this->deadline());

        return $result instanceof ReplicationResult
            ? $result
            : ReplicationResult::success($successMessage);
    }

    /**
     * @param  list<string>  $command
     * @param  list<RcloneRemoteConfiguration>  $remotes
     */
    private function execute(array $command, array $remotes, float $deadline): ProcessResultContract|ReplicationResult
    {
        $environment = [];
        $sensitiveValues = [];
        $keys = [];

        foreach ($remotes as $remote) {
            $prefix = $remote->location().'/';
            foreach ($command as $argument) {
                if (str_starts_with($argument, $prefix)) {
                    $key = substr($argument, strlen($prefix));
                    $keys[] = $key;
                    $keys[] = basename($key);
                }
            }
            $environment = [...$environment, ...$remote->environment];
            $sensitiveValues = [...$sensitiveValues, ...$remote->sensitiveValues];
        }

        $statsInterval = max(1, intdiv($this->processIdleTimeout, 2));
        $command = [
            ...$command,
            '--stats',
            "{$statsInterval}s",
            '--stats-one-line',
            '--stats-log-level',
            'NOTICE',
            '--use-json-log',
        ];
        $remaining = min($this->processTimeout, (int) ceil($deadline - $this->now()));

        if ($remaining < 1) {
            return ReplicationResult::failure('Rclone timed out; the operation can be retried.', retryable: true, cause: ProviderFailure::LocalTimeout);
        }

        try {
            $result = Process::env($environment)
                ->timeout($remaining)
                ->idleTimeout($this->processIdleTimeout)
                ->run($command);
        } catch (ProcessTimedOutException) {
            return ReplicationResult::failure('Rclone timed out; the operation can be retried.', retryable: true, cause: ProviderFailure::LocalTimeout);
        } catch (ProcessSignaledException) {
            return ReplicationResult::failure('Rclone was interrupted by a signal; the operation can be retried.', retryable: true, cause: ProviderFailure::Signaled);
        } catch (Throwable $failure) {
            return ReplicationResult::failure(
                message: $this->sanitize($failure->getMessage(), $sensitiveValues, 'Rclone could not be started.'),
                retryable: false,
            );
        }

        if ($result->successful()) {
            return $result;
        }

        return $this->failedResult(
            result: $result,
            sensitiveValues: $sensitiveValues,
            backend: count($remotes) === 1 ? $remotes[0]->disk : null,
            keys: $keys,
        );
    }

    private function verifyChecksum(
        RcloneRemoteConfiguration $remote,
        string $path,
        string $expectedChecksum,
        string $label,
        float $deadline,
    ): ReplicationResult {
        $result = $this->execute(
            ['rclone', 'hashsum', 'SHA-256', $remote->location($path), '--download'],
            [$remote],
            $deadline,
        );

        if ($result instanceof ReplicationResult) {
            return $result;
        }

        $matches = [];
        $matched = preg_match('/^([a-f0-9]{64})\s/m', $result->output(), $matches) === 1;

        return $matched && hash_equals($expectedChecksum, $matches[1])
            ? ReplicationResult::success("{$label} checksum verified.")
            : ReplicationResult::failure("{$label} object does not match the expected checksum.", retryable: false, cause: ProviderFailure::Permanent, affectedBackend: $remote->disk);
    }

    private function deleteTemporaryObject(
        RcloneRemoteConfiguration $target,
        string $temporaryPath,
        float $deadline,
    ): ReplicationResult {
        $result = $this->run(
            command: ['rclone', 'deletefile', $target->location($temporaryPath)],
            remotes: [$target],
            successMessage: 'Removed staged replication object.',
            deadline: $deadline,
        );

        return $result->cause === ProviderFailure::MissingObject
            ? ReplicationResult::success('Staged replication object was already absent.')
            : $result;
    }

    /** @return list<string> */
    private function copyCommand(
        string $source,
        string $target,
        ReplicationIdentity $identity,
        bool $applyVisibility,
        VisibilityStrategy $visibilityStrategy,
    ): array {
        $command = ['rclone', 'copyto', $source, $target, '--metadata', '--ignore-times'];

        if ($visibilityStrategy === VisibilityStrategy::AclManaged && $applyVisibility && $identity->visibility !== null) {
            $command = [
                ...$command,
                '--s3-acl',
                $identity->visibility === 'public' ? 'public-read' : 'private',
            ];
        }

        if ($visibilityStrategy === VisibilityStrategy::AclManaged && ! $applyVisibility) {
            $command = [...$command, '--s3-acl', 'private'];
        }

        foreach ($identity->metadata as $key => $value) {
            if ($key !== '' && $value !== null) {
                $command = [...$command, '--metadata-set', "{$key}=".$this->metadataValue($value)];
            }
        }

        $command = [
            ...$command,
            '--metadata-set',
            "resilient-generation={$identity->generation}",
            '--metadata-set',
            "resilient-checksum={$identity->checksum}",
        ];

        if ($identity->operationUuid !== null) {
            $command = [...$command, '--metadata-set', "resilient-operation-uuid={$identity->operationUuid}"];
        }

        if ($identity->visibility !== null) {
            $command = [...$command, '--metadata-set', "resilient-visibility={$identity->visibility}"];
        }

        if ($identity->contentType !== null) {
            $command = [...$command, '--metadata-set', "content-type={$identity->contentType}"];
        }

        return $command;
    }

    private function metadataValue(bool|float|int|string $value): string
    {
        return match (true) {
            is_bool($value) => $value ? 'true' : 'false',
            default => (string) $value,
        };
    }

    /**
     * @param  list<string>  $excludes
     * @return array<string, array{size: int, mime_type: ?string, visibility: ?string, metadata: array<string, mixed>}>|ReplicationResult
     */
    private function metadataManifest(
        RcloneRemoteConfiguration $remote,
        ReplicationScope $scope,
        array $excludes,
        float $deadline,
    ): array|ReplicationResult {
        $result = $this->execute([
            'rclone',
            'lsjson',
            $remote->location($scope->prefix),
            '--recursive',
            '--files-only',
            '--metadata',
            '--no-modtime',
            ...$excludes,
        ], [$remote], $deadline);

        if ($result instanceof ReplicationResult) {
            return $result;
        }

        try {
            $items = json_decode($result->output(), true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return ReplicationResult::failure('Rclone returned an invalid metadata manifest.', retryable: false);
        }

        if (! is_array($items)) {
            return ReplicationResult::failure('Rclone returned an invalid metadata manifest.', retryable: false);
        }

        $manifest = [];

        foreach ($items as $item) {
            if (! is_array($item) || ! is_string($item['Path'] ?? null)) {
                return ReplicationResult::failure('Rclone returned an invalid metadata manifest.', retryable: false);
            }

            $metadata = $this->normalizeMetadata(
                is_array($item['Metadata'] ?? null) ? $item['Metadata'] : [],
            );
            $path = implode('/', array_filter([
                trim($scope->prefix, '/'),
                ltrim($item['Path'], '/'),
            ], fn (string $part): bool => $part !== ''));
            $visibility = $this->effectiveVisibility($remote, $path, $deadline);

            if ($visibility instanceof ReplicationResult) {
                return $visibility;
            }

            if (isset($metadata['resilient-visibility']) && $metadata['resilient-visibility'] !== $visibility) {
                return ReplicationResult::failure(
                    'Object visibility does not match its durable intent.',
                    retryable: false,
                );
            }

            $manifest[$item['Path']] = [
                'size' => (int) ($item['Size'] ?? 0),
                'mime_type' => is_string($item['MimeType'] ?? null)
                    ? strtolower(trim($item['MimeType']))
                    : null,
                'visibility' => $visibility,
                'metadata' => $metadata,
            ];
        }

        ksort($manifest);

        return $manifest;
    }

    private function effectiveVisibility(
        RcloneRemoteConfiguration $remote,
        string $path,
        float $deadline,
    ): string|ReplicationResult {
        if ($remote->visibilityStrategy === VisibilityStrategy::BucketPolicyManaged) {
            return $remote->fixedVisibility
                ?? ReplicationResult::failure('Bucket-policy visibility is invalid.', retryable: false);
        }

        if ($this->now() >= $deadline) {
            return $this->visibilityTimeout();
        }

        try {
            $visibility = (new PhysicalDiskFactory($this->filesystems))->disk($remote->disk)->getVisibility($path);
        } catch (Throwable $failure) {
            $cause = ProviderFailureClassifier::exception($failure);

            return ReplicationResult::failure(
                'Object ACL visibility could not be verified.',
                retryable: $cause !== ProviderFailure::Permanent,
                unavailable: $cause === ProviderFailure::Unavailable,
                unavailableBackend: $cause === ProviderFailure::Unavailable ? $remote->disk : null,
                affectedBackend: $remote->disk,
                cause: $cause,
            );
        }

        if ($this->now() >= $deadline) {
            return $this->visibilityTimeout();
        }

        return in_array($visibility, ['public', 'private'], true)
            ? $visibility
            : ReplicationResult::failure('Object ACL visibility is invalid.', retryable: false);
    }

    /**
     * @param  array<array-key, mixed>  $metadata
     * @return array<string, string>
     */
    private function normalizeMetadata(array $metadata): array
    {
        $normalized = [];
        $providerSpecific = ['atime', 'btime', 'content-type', 'md5chksum', 'mtime', 'utime'];

        foreach ($metadata as $key => $value) {
            if (! is_string($key) || ! is_scalar($value)) {
                continue;
            }

            $key = strtolower(trim($key));

            if ($key === '' || in_array($key, $providerSpecific, true)) {
                continue;
            }

            $normalized[$key] = trim($this->metadataValue($value));
        }

        ksort($normalized);

        return $normalized;
    }

    private function deadline(): float
    {
        return $this->now() + $this->processTimeout;
    }

    private function now(): float
    {
        return ($this->clock)();
    }

    private function visibilityTimeout(): ReplicationResult
    {
        return ReplicationResult::failure(
            'Object ACL visibility verification timed out; the operation can be retried.',
            retryable: true,
            cause: ProviderFailure::LocalTimeout,
        );
    }

    /**
     * @param  list<string>  $sensitiveValues
     * @param  list<string>  $keys
     */
    private function failedResult(ProcessResultContract $result, array $sensitiveValues, ?string $backend, array $keys): ReplicationResult
    {
        $stderr = $this->diagnostic($result->errorOutput(), $keys);
        $detail = $stderr ?: $this->diagnostic($result->output(), $keys);
        $message = $this->sanitize($detail, $sensitiveValues, 'Rclone failed without diagnostic output.');
        $cause = ProviderFailureClassifier::rclone(stderr: $stderr, exitCode: $result->exitCode(), fallback: $detail);

        return ReplicationResult::failure(
            message: $message,
            retryable: ! in_array($cause, [ProviderFailure::Permanent, ProviderFailure::MissingObject], true),
            exitCode: $result->exitCode(),
            unavailable: $cause === ProviderFailure::Unavailable,
            unavailableBackend: $cause === ProviderFailure::Unavailable ? $backend : null,
            affectedBackend: $backend,
            cause: $cause,
        );
    }

    /** @param list<string> $keys */
    private function diagnostic(string $output, array $keys): string
    {
        $messages = [];
        foreach (explode("\n", trim($output)) as $line) {
            $entry = json_decode($line, true);
            // rclone logs the object separately. Never classify object, stats or metadata fields.
            $message = is_array($entry) ? ($entry['msg'] ?? '') : $line;
            if (! is_string($message)) {
                continue;
            }
            // Only remove object references, never a provider field named like the key.
            foreach ($keys as $key) {
                if ($key !== '') {
                    $message = str_replace(['"'.$key.'"', "'".$key."'"], '[object]', $message);
                    if (! is_array($entry)) {
                        $message = preg_replace('~^.*?\b(?:ERROR|NOTICE|DEBUG|INFO)\s*:\s*'.preg_quote($key, '~').':\s*~', '[object]: ', $message) ?? '';
                    }
                }
            }
            $messages[] = $message;
        }

        return trim(implode("\n", $messages));
    }

    /** @param list<string> $sensitiveValues */
    private function sanitize(string $message, array $sensitiveValues, string $fallback): string
    {
        $message = str_replace($sensitiveValues, '[redacted]', $message);
        $message = preg_replace(
            '/(?i)(access[_ -]?key(?:[_ -]?id)?|secret(?:[_ -]?access[_ -]?key)?|session[_ -]?token|password)\s*[=:]\s*\S+/',
            '$1=[redacted]',
            $message,
        ) ?? '';
        $message = trim(preg_replace('/\s+/', ' ', $message) ?? '');

        return $message === '' ? $fallback : substr($message, 0, 1000);
    }
}
