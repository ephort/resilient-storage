<?php

namespace Ephort\ResilientStorage\Filesystem;

use Carbon\CarbonImmutable;
use Closure;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Enums\BackendFailureType;
use Ephort\ResilientStorage\Enums\BackendOperation;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Events\StorageAuthenticationFailed;
use Ephort\ResilientStorage\Events\StorageFailedOver;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Exceptions\NoStorageBackendAvailableException;
use Ephort\ResilientStorage\Exceptions\StorageAuthenticationException;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageState;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\BackendFailure;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\LogicalDiskMutationLock;
use Ephort\ResilientStorage\Support\ReservedStoragePath;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Cache\Lock as CacheLock;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\LockTimeoutException;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use InvalidArgumentException;
use League\Flysystem\Config;
use League\Flysystem\FileAttributes;
use League\Flysystem\FilesystemAdapter;
use League\Flysystem\StorageAttributes;
use League\Flysystem\UnableToReadFile;
use League\Flysystem\UnableToRetrieveMetadata;
use League\Flysystem\UnableToSetVisibility;
use League\Flysystem\Visibility;
use RuntimeException;
use Throwable;

final class StorageCoordinator
{
    private ?CacheLock $activeMutationLock = null;

    private ?float $activeMutationDeadline = null;

    /** @var list<string> */
    private array $pendingDispatches = [];

    private readonly Closure $clock;

    public function __construct(
        private readonly LogicalDiskMapping $mapping,
        private readonly FilesystemAdapter $preferred,
        private readonly FilesystemAdapter $fallback,
        private readonly StorageStateManager $states,
        private readonly ReplicationOutbox $outbox,
        private readonly BackendFailureClassifier $failures,
        private readonly TemporaryStreamSpool $spool,
        private readonly CacheFactory $cache,
        private readonly ?StorageJobDispatcher $jobs = null,
        private readonly BackendVisibilityConfiguration $visibilityConfiguration = new BackendVisibilityConfiguration,
        ?Closure $clock = null,
        private readonly ?EventDispatcher $events = null,
    ) {
        $this->clock = $clock ?? static fn (): float => hrtime(true) / 1_000_000_000;
    }

    public function fileExists(string $path): bool
    {
        if ($this->outbox->isTombstoned($this->mapping->logicalDisk, $path)) {
            return false;
        }

        return $this->readOperation(
            path: $path,
            operation: BackendOperation::Read,
            callback: fn (FilesystemAdapter $adapter): bool => $adapter->fileExists($path),
        );
    }

    public function directoryExists(string $path): bool
    {
        return $this->readOperation(
            path: $path,
            operation: BackendOperation::List,
            callback: fn (FilesystemAdapter $adapter): bool => $adapter->directoryExists($path),
        );
    }

    public function read(string $path): string
    {
        $this->guardTombstone($path);

        return $this->readOperation(
            path: $path,
            operation: BackendOperation::Read,
            callback: fn (FilesystemAdapter $adapter): string => $adapter->read($path),
        );
    }

    /** @return resource */
    public function readStream(string $path)
    {
        $this->guardTombstone($path);

        return $this->readOperation(
            path: $path,
            operation: BackendOperation::Read,
            callback: fn (FilesystemAdapter $adapter) => $this->bufferedReadStream($adapter, $path),
        );
    }

    public function write(string $path, ReplayableContent $content, Config $config): void
    {
        $this->assertApplicationPath($path);
        $this->withMutationLock(fn () => $this->writeUnlocked($path, $content, $config));
    }

    /** Returns whether both replicas acknowledged the write synchronously. */
    private function writeUnlocked(string $path, ReplayableContent $content, Config $config): bool
    {
        $config = $this->withVisibilityIntent($config);
        $metadata = $this->durableMetadata($config);

        return $this->outbox->withPreparedMutation(
            mapping: $this->mapping,
            path: $path,
            type: ReplicationOperationType::Copy,
            checksum: $content->checksum(),
            objectMetadata: $metadata,
            at: CarbonImmutable::now(),
            callback: function (StorageMutation $mutation) use ($content, $config): bool {
                $writeConfig = $this->withIdentityMetadata($config, $mutation);

                return $this->applyMutation(
                    mutation: $mutation,
                    operation: BackendOperation::Write,
                    callback: function (FilesystemAdapter $adapter) use ($content, $mutation, $writeConfig): void {
                        $stream = $content->openStream();

                        try {
                            $adapter->writeStream(
                                $mutation->path,
                                $stream,
                                $this->configForBackend(
                                    config: $writeConfig,
                                    backend: $this->backendName($adapter),
                                    writeSize: $content->size(),
                                ),
                            );
                        } finally {
                            if (is_resource($stream)) {
                                fclose($stream);
                            }
                        }
                    },
                );
            },
        );
    }

    public function delete(string $path): void
    {
        $this->assertApplicationPath($path);
        $this->withMutationLock(fn () => $this->deleteUnlocked($path));
    }

    private function deleteUnlocked(string $path): void
    {
        $this->outbox->withPreparedMutation(
            mapping: $this->mapping,
            path: $path,
            type: ReplicationOperationType::Delete,
            checksum: null,
            objectMetadata: [],
            at: CarbonImmutable::now(),
            callback: function (StorageMutation $mutation): void {
                $this->applyMutation(
                    mutation: $mutation,
                    operation: BackendOperation::Delete,
                    callback: function (FilesystemAdapter $adapter) use ($mutation): void {
                        $adapter->delete($mutation->path);
                    },
                );
            },
        );
    }

    public function createDirectory(string $path, Config $config): void
    {
        $this->assertApplicationPath($path);
        $this->validateVisibilityOptions($config);
        $this->withMutationLock(function () use ($path, $config): void {
            // Directory markers bypass the replication outbox's mutation guard.
            $state = $this->states->current($this->mapping->logicalDisk);
            if ($state->adoptionUuid !== null) {
                throw new InvalidStorageConfigurationException('Storage mutations are paused during adoption.');
            }
            if ($state->adoptedNamespace !== null) {
                throw new InvalidStorageConfigurationException('Adopted S3 disks use implicit directories. Write a file under the desired prefix.');
            }
            $this->readOperation(
                path: $path,
                operation: BackendOperation::Write,
                callback: function (FilesystemAdapter $adapter) use ($path, $config): void {
                    $adapter->createDirectory($path, $this->configForBackend($config, $this->backendName($adapter)));
                },
            );
        });
    }

    public function deleteDirectory(string $path): void
    {
        $this->assertApplicationPath($path);
        $this->withMutationLock(function () use ($path): void {
            $entries = $this->listContents($path, true);

            foreach ($entries as $entry) {
                if ($entry->isFile()) {
                    $this->deleteUnlocked($entry->path());
                }
            }
        });
    }

    public function setVisibility(string $path, string $visibility): void
    {
        $this->assertApplicationPath($path);
        $replicated = $this->withMutationLock(fn () => $this->setVisibilityUnlocked($path, $visibility));

        // A retry can see a private authoritative copy while the standby is still public.
        if (! $replicated && $visibility === Visibility::PRIVATE
            && ($this->visibilityStrategy($this->mapping->preferredBackend) === VisibilityStrategy::AclManaged
                || $this->visibilityStrategy($this->mapping->fallbackBackend) === VisibilityStrategy::AclManaged)) {
            throw UnableToSetVisibility::atLocation($path, 'Private visibility was not confirmed on both backends.');
        }
    }

    private function setVisibilityUnlocked(string $path, string $visibility): bool
    {
        $stream = $this->readStream($path);

        try {
            $content = $this->spool->spool($stream);
        } finally {
            fclose($stream);
        }

        try {
            $config = new Config([Config::OPTION_VISIBILITY => $visibility]);
            $config = $this->withDeclaredMetadata($config, $path);
            $mimeType = $this->mimeType($path)->mimeType();

            if ($mimeType !== null) {
                $config = $config->withSetting('ContentType', $mimeType);
            }

            return $this->writeUnlocked($path, $content, $config);
        } finally {
            $content->cleanup();
        }
    }

    public function visibility(string $path): FileAttributes
    {
        return $this->metadata(
            path: $path,
            type: 'visibility',
            callback: function (FilesystemAdapter $adapter) use ($path): FileAttributes {
                $backend = $this->backendName($adapter);

                if ($this->visibilityStrategy($backend) === VisibilityStrategy::AclManaged) {
                    return $adapter->visibility($path);
                }

                $adapter->fileSize($path);

                return new FileAttributes(
                    path: $path,
                    visibility: $this->outbox->declaredVisibility($this->mapping->logicalDisk, $path)
                        ?? $this->visibilityConfiguration->bucketPolicyVisibility($backend),
                );
            },
        );
    }

    public function mimeType(string $path): FileAttributes
    {
        return $this->metadata(
            path: $path,
            type: 'mime_type',
            callback: fn (FilesystemAdapter $adapter): FileAttributes => $adapter->mimeType($path),
        );
    }

    public function lastModified(string $path): FileAttributes
    {
        return $this->metadata(
            path: $path,
            type: 'last_modified',
            callback: fn (FilesystemAdapter $adapter): FileAttributes => $adapter->lastModified($path),
        );
    }

    public function fileSize(string $path): FileAttributes
    {
        return $this->metadata(
            path: $path,
            type: 'file_size',
            callback: fn (FilesystemAdapter $adapter): FileAttributes => $adapter->fileSize($path),
        );
    }

    /** @return iterable<StorageAttributes> */
    public function listContents(string $path, bool $deep): iterable
    {
        $entries = $this->readOperation(
            path: $path,
            operation: BackendOperation::List,
            callback: fn (FilesystemAdapter $adapter): array => iterator_to_array($adapter->listContents($path, $deep), false),
        );
        $backend = $this->states->current($this->mapping->logicalDisk)->activeBackend;

        foreach ($entries as $entry) {
            if (! $this->isReservedPath($entry->path())
                && (! $entry->isFile()
                    || $this->outbox->isReadableFrom($this->mapping->logicalDisk, $entry->path(), $backend))) {
                yield $entry;
            }
        }
    }

    public function copy(string $source, string $destination, Config $config): void
    {
        $this->assertApplicationPath($source);
        $this->assertApplicationPath($destination);
        $this->withMutationLock(fn () => $this->copyUnlocked($source, $destination, $config));
    }

    private function copyUnlocked(string $source, string $destination, Config $config): void
    {
        $stream = $this->readStream($source);

        try {
            $content = $this->spool->spool($stream);
        } finally {
            fclose($stream);
        }

        try {
            $config = $this->withDeclaredMetadata($config, $source);

            if ($config->get(Config::OPTION_VISIBILITY) === null) {
                $config = $config->withSetting(Config::OPTION_VISIBILITY, $this->visibility($source)->visibility());
            }

            if ($config->get('ContentType') === null) {
                $mimeType = $this->mimeType($source)->mimeType();

                if ($mimeType !== null) {
                    $config = $config->withSetting('ContentType', $mimeType);
                }
            }

            $this->writeUnlocked($destination, $content, $config);
        } finally {
            $content->cleanup();
        }
    }

    public function move(string $source, string $destination, Config $config): void
    {
        $this->assertApplicationPath($source);
        $this->assertApplicationPath($destination);
        $this->withMutationLock(function () use ($source, $destination, $config): void {
            $this->copyUnlocked($source, $destination, $config);
            $this->deleteUnlocked($source);
        });
    }

    /**
     * @template T
     *
     * @param  Closure(FilesystemAdapter): T  $callback
     * @return T
     */
    private function readOperation(string $path, BackendOperation $operation, Closure $callback): mixed
    {
        $state = $this->states->current($this->mapping->logicalDisk);
        if (! AdoptionLayout::matchesNamespace($this->mapping->logicalDisk, $state->adoptedNamespace)) {
            throw new InvalidStorageConfigurationException('Restore the verified storage mapping before reading this adopted disk.');
        }
        $backend = $state->activeBackend;

        $assertReadable = function (string $backend) use ($operation, $path): void {
            if ($operation->isObjectLookup()
                && ! $this->outbox->isReadableFrom($this->mapping->logicalDisk, $path, $backend)) {
                throw new NoStorageBackendAvailableException(
                    "The current generation of [{$this->mapping->logicalDisk}:{$path}] is not yet readable.",
                );
            }
        };
        $assertReadable($backend);

        try {
            $result = $callback($this->backend($backend));
            $this->recordSuccess($backend);

            return $result;
        } catch (Throwable $failure) {
            $classification = $this->classifyAndRecordFailure($failure, $operation, $state, $backend);

            if ($classification->type === BackendFailureType::MissingObject) {
                throw $failure;
            }

            $retryBackend = $this->retryBackend($path, $operation, $failure, $classification, $state, $backend);
            $assertReadable($retryBackend);

            try {
                $result = $callback($this->backend($retryBackend));
                $this->recordSuccess($retryBackend);

                return $result;
            } catch (Throwable $retryFailure) {
                $retryState = $this->states->current($this->mapping->logicalDisk);
                $retryClassification = $this->classifyAndRecordFailure($retryFailure, $operation, $retryState, $retryBackend);

                if ($retryClassification->type === BackendFailureType::MissingObject) {
                    throw new NoStorageBackendAvailableException(
                        "The fallback could not establish [{$path}] after the active backend failed.",
                        previous: $retryFailure,
                    );
                }

                $this->throwClassified($retryFailure, $retryClassification, $operation, $retryBackend);
            }
        }
    }

    /** @param Closure(FilesystemAdapter): mixed $callback */
    private function applyMutation(
        StorageMutation $mutation,
        BackendOperation $operation,
        Closure $callback,
    ): bool {
        $operationTimeout = max(1, (int) config('resilient-storage.timeouts.operation', 30));
        $standbyTimeout = max(1, (int) config('resilient-storage.standby.timeout', 5));
        $this->assertMutationLockBudget($operationTimeout + $standbyTimeout);
        $backend = $mutation->initialBackend;

        try {
            $callback($this->backend($backend));
            $this->recordSuccess($backend);
        } catch (Throwable $failure) {
            $state = $this->states->current($this->mapping->logicalDisk);
            $classification = $this->classifyAndRecordFailure($failure, $operation, $state, $backend);

            if ($operation === BackendOperation::Delete && $classification->type === BackendFailureType::MissingObject) {
                // Absence is a successful physical delete.
            } else {
                $backend = $this->retryBackend(
                    path: $mutation->path,
                    operation: $operation,
                    failure: $failure,
                    classification: $classification,
                    state: $state,
                    backend: $backend,
                    currentOperationUuid: $mutation->operationUuid,
                );

                try {
                    $callback($this->backend($backend));
                    $this->recordSuccess($backend);
                } catch (Throwable $retryFailure) {
                    $retryState = $this->states->current($this->mapping->logicalDisk);
                    $retryClassification = $this->classifyAndRecordFailure($retryFailure, $operation, $retryState, $backend);

                    if ($operation !== BackendOperation::Delete || $retryClassification->type !== BackendFailureType::MissingObject) {
                        $this->throwClassified(
                            $retryFailure,
                            $retryClassification,
                            $operation,
                            $backend,
                            $mutation->operationUuid,
                        );
                    }
                }
            }
        }

        $this->assertMutationLockOwnership();
        $authoritative = $this->outbox->markAuthoritativeApplied(
            uuid: $mutation->operationUuid,
            mapping: $this->mapping,
            backend: $backend,
            at: CarbonImmutable::now(),
        );

        if (! $authoritative) {
            throw new NoStorageBackendAvailableException(
                "Mutation [{$mutation->operationUuid}] lost ownership before authoritative confirmation.",
            );
        }

        $target = $this->mapping->oppositeOf($backend);

        if (! (bool) config('resilient-storage.standby.enabled', true)
            || $this->standbySuspended(source: $backend, target: $target, operation: $operation)) {
            $this->markPending($mutation->operationUuid, null);

            return false;
        }

        try {
            $this->assertMutationLockBudget($standbyTimeout);
            $callback($this->backend($target));
            $this->assertMutationLockOwnership();
            $this->recordSuccess($target);

            return $this->outbox->completeSynchronously($mutation->operationUuid, CarbonImmutable::now());
        } catch (Throwable $failure) {
            $state = $this->states->current($this->mapping->logicalDisk);
            $classification = $this->classifyAndRecordFailure($failure, $operation, $state, $target);

            if ($operation === BackendOperation::Delete && $classification->type === BackendFailureType::MissingObject) {
                $this->recordSuccess($target);

                return $this->outbox->completeSynchronously($mutation->operationUuid, CarbonImmutable::now());
            }

            if ($classification->critical) {
                if ($this->outbox->failStandby($mutation->operationUuid, $classification->type->value)) {
                    $this->events?->dispatch(new StorageReplicationPermanentlyFailed(
                        logicalDisk: $this->mapping->logicalDisk,
                        backendRole: $this->mapping->roleOf($target),
                        epoch: $mutation->stateEpoch,
                        operationUuid: $mutation->operationUuid,
                        generation: $mutation->generation,
                        context: ['reason' => $classification->type->value],
                    ));
                }
                $this->throwClassified($failure, $classification, $operation, $target, $mutation->operationUuid);
            }

            $this->markPending(
                uuid: $mutation->operationUuid,
                error: $failure::class,
                throttled: $classification->type === BackendFailureType::Throttled,
            );

            return false;
        }
    }

    private function standbySuspended(string $source, string $target, BackendOperation $operation): bool
    {
        $state = FailoverState::query()->useWritePdo()->where('logical_disk', $this->mapping->logicalDisk)->firstOrFail();

        // During catch-up new mutations must use the same bounded worker slots.
        return ProviderRecovery::suspended($state, $target)
            || ProviderRecovery::limit($state, $target) !== PHP_INT_MAX
            || ($operation === BackendOperation::Write && (ProviderRecovery::suspended($state, $source)
                || ProviderRecovery::limit($state, $source) !== PHP_INT_MAX));
    }

    private function retryBackend(
        string $path,
        BackendOperation $operation,
        Throwable $failure,
        BackendFailure $classification,
        StorageState $state,
        string $backend,
        ?string $currentOperationUuid = null,
    ): string {
        if ($classification->critical || ! $classification->mayFailOver) {
            $this->throwClassified($failure, $classification, $operation, $backend, $currentOperationUuid);
        }

        if ($backend !== $this->mapping->preferredBackend
            || ! $this->mapping->automaticFailover
            || ! $state->fallbackReady) {
            throw new NoStorageBackendAvailableException(
                "No backend can serve [{$operation->value}] for [{$this->mapping->logicalDisk}:{$path}].",
                previous: $failure,
            );
        }

        $transition = $this->states->failOver(
            mapping: $this->mapping,
            expectedEpoch: $state->epoch,
            excludingOperationUuid: $currentOperationUuid,
        );

        if ($transition->outcome === StateTransitionOutcome::Applied) {
            $this->events?->dispatch(new StorageFailedOver(
                logicalDisk: $this->mapping->logicalDisk,
                backendRole: BackendRole::Fallback,
                epoch: $transition->state->epoch,
                operationUuid: $currentOperationUuid,
                context: ['operation' => $operation->value],
            ));
        }

        if ($transition->state->activeBackend !== $this->mapping->fallbackBackend
            || ! $transition->state->fallbackReady) {
            throw new NoStorageBackendAvailableException(
                "No backend can serve [{$operation->value}] for [{$this->mapping->logicalDisk}:{$path}].",
                previous: $failure,
            );
        }

        if ($this->outbox->isTombstoned($this->mapping->logicalDisk, $path)
            && in_array($operation, [BackendOperation::Read, BackendOperation::Metadata], true)) {
            throw UnableToReadFile::fromLocation($path, 'The object is logically deleted.');
        }

        return $this->mapping->fallbackBackend;
    }

    private function classifyAndRecordFailure(
        Throwable $failure,
        BackendOperation $operation,
        StorageState $state,
        string $backend,
    ): BackendFailure {
        $failures = $backend === $this->mapping->preferredBackend
            ? $state->preferredConsecutiveFailures + 1
            : $state->fallbackConsecutiveFailures + 1;
        $classification = $this->failures->classify($failure, $operation, $failures);

        if ($classification->type === BackendFailureType::MissingObject) {
            return $classification;
        }

        $cause = ProviderFailureClassifier::exception($failure);
        if ($cause === ProviderFailure::Permanent && ! $classification->critical) {
            $classification = new BackendFailure(
                type: BackendFailureType::Configuration,
                retryable: false,
                mayFailOver: false,
                critical: true,
            );
        }

        $this->recordFailure($backend, $cause);

        return $classification;
    }

    private function throwClassified(
        Throwable $failure,
        BackendFailure $classification,
        BackendOperation $operation,
        string $backend,
        ?string $operationUuid = null,
    ): never {
        if ($classification->type === BackendFailureType::Authentication) {
            $state = $this->states->current($this->mapping->logicalDisk);
            $this->events?->dispatch(new StorageAuthenticationFailed(
                logicalDisk: $this->mapping->logicalDisk,
                backendRole: $backend === $this->mapping->preferredBackend
                    ? BackendRole::Preferred
                    : BackendRole::Fallback,
                epoch: $state->epoch,
                operationUuid: $operationUuid,
                context: ['operation' => $operation->value],
            ));

            throw new StorageAuthenticationException(
                "Authentication failed during [{$operation->value}] on logical disk [{$this->mapping->logicalDisk}].",
                previous: $failure,
            );
        }

        if ($classification->critical) {
            throw new InvalidStorageConfigurationException(
                "Storage failed closed during [{$operation->value}] on logical disk [{$this->mapping->logicalDisk}].",
                previous: $failure,
            );
        }

        throw new NoStorageBackendAvailableException(
            "No backend can serve [{$operation->value}] on logical disk [{$this->mapping->logicalDisk}].",
            previous: $failure,
        );
    }

    private function guardTombstone(string $path): void
    {
        if ($this->outbox->isTombstoned($this->mapping->logicalDisk, $path)) {
            throw UnableToReadFile::fromLocation($path, 'The object is logically deleted.');
        }
    }

    /** @param Closure(FilesystemAdapter): FileAttributes $callback */
    private function metadata(string $path, string $type, Closure $callback): FileAttributes
    {
        if ($this->outbox->isTombstoned($this->mapping->logicalDisk, $path)) {
            throw UnableToRetrieveMetadata::create($path, $type, 'The object is logically deleted.');
        }

        return $this->readOperation(
            path: $path,
            operation: BackendOperation::Metadata,
            callback: $callback,
        );
    }

    /** @return resource */
    private function bufferedReadStream(FilesystemAdapter $adapter, string $path)
    {
        $source = $adapter->readStream($path);
        $buffer = fopen('php://temp', 'w+b');

        if ($buffer === false) {
            fclose($source);

            throw new RuntimeException('Unable to allocate a buffered read stream.');
        }

        try {
            if (stream_copy_to_stream($source, $buffer) === false || ! rewind($buffer)) {
                throw new RuntimeException("Unable to buffer [{$path}] for a resilient read.");
            }
        } catch (Throwable $failure) {
            fclose($buffer);

            throw $failure;
        } finally {
            fclose($source);
        }

        return $buffer;
    }

    private function backend(string $backend): FilesystemAdapter
    {
        return $this->mapping->roleOf($backend) === BackendRole::Preferred
            ? $this->preferred
            : $this->fallback;
    }

    private function backendName(FilesystemAdapter $adapter): string
    {
        return $adapter === $this->preferred
            ? $this->mapping->preferredBackend
            : $this->mapping->fallbackBackend;
    }

    private function visibilityStrategy(string $backend): VisibilityStrategy
    {
        $configuration = config("filesystems.disks.{$backend}");

        return is_array($configuration) && ($configuration['driver'] ?? null) === 's3'
            ? $this->visibilityConfiguration->forDisk($backend)
            : VisibilityStrategy::AclManaged;
    }

    private function withVisibilityIntent(Config $config): Config
    {
        $this->validateVisibilityOptions($config);
        $requested = $config->get(Config::OPTION_VISIBILITY);

        foreach ([$this->mapping->preferredBackend, $this->mapping->fallbackBackend] as $backend) {
            if ($this->visibilityStrategy($backend) !== VisibilityStrategy::BucketPolicyManaged) {
                continue;
            }
            $declared = $this->visibilityConfiguration->bucketPolicyVisibility($backend);

            if ($requested !== null && $requested !== $declared) {
                throw new InvalidStorageConfigurationException(
                    "Requested visibility [{$requested}] conflicts with bucket policy for physical disk [{$backend}].",
                );
            }
            $requested = $declared;
        }

        return $requested === null
            ? $config
            : $config->withSetting(Config::OPTION_VISIBILITY, $requested);
    }

    private function validateVisibilityOptions(Config $config): void
    {
        foreach ([$this->mapping->preferredBackend, $this->mapping->fallbackBackend] as $backend) {
            if ($this->visibilityStrategy($backend) !== VisibilityStrategy::BucketPolicyManaged) {
                continue;
            }

            $declared = $this->visibilityConfiguration->bucketPolicyVisibility($backend);

            foreach ([Config::OPTION_VISIBILITY, Config::OPTION_DIRECTORY_VISIBILITY] as $option) {
                $requested = $config->get($option);

                if ($requested !== null && $requested !== $declared) {
                    throw new InvalidStorageConfigurationException(
                        "Requested visibility [{$requested}] conflicts with bucket policy for physical disk [{$backend}].",
                    );
                }
            }
        }
    }

    private function configForBackend(Config $config, string $backend, ?int $writeSize = null): Config
    {
        $configuration = config("filesystems.disks.{$backend}");

        if (is_array($configuration) && ($configuration['driver'] ?? null) === 's3' && $writeSize !== null) {
            // A single bounded PutObject avoids aggregate multipart request deadlines.
            $config = $config->withSetting('mup_threshold', $writeSize + 1);
        }

        if ($this->visibilityStrategy($backend) === VisibilityStrategy::BucketPolicyManaged) {
            $declared = $this->visibilityConfiguration->bucketPolicyVisibility($backend);

            foreach ([Config::OPTION_VISIBILITY, Config::OPTION_DIRECTORY_VISIBILITY] as $option) {
                $requested = $config->get($option);

                if ($requested !== null && $requested !== $declared) {
                    throw new InvalidStorageConfigurationException(
                        "Requested visibility [{$requested}] conflicts with bucket policy for physical disk [{$backend}].",
                    );
                }
            }

            $config = $config->withoutSettings(Config::OPTION_VISIBILITY, Config::OPTION_DIRECTORY_VISIBILITY);
        } elseif (($configuration['driver'] ?? null) === 's3' && $config->get(Config::OPTION_VISIBILITY) === Visibility::PRIVATE) {
            // An inherited S3 ACL takes precedence over Flysystem visibility.
            $config = $config->withSetting('ACL', 'private');
        }

        return $config;
    }

    private function isReservedPath(string $path): bool
    {
        return ReservedStoragePath::contains($path);
    }

    private function assertApplicationPath(string $path): void
    {
        if ($this->isReservedPath($path)) {
            throw new InvalidArgumentException("Path [{$path}] is reserved for resilient storage internals.");
        }
    }

    private function recordSuccess(string $backend): void
    {
        $this->states->recordSuccess(
            logicalDisk: $this->mapping->logicalDisk,
            backend: $this->mapping->roleOf($backend),
            at: CarbonImmutable::now(),
        );
    }

    private function recordFailure(string $backend, ProviderFailure $cause): void
    {
        $at = CarbonImmutable::now();
        $role = $this->mapping->roleOf($backend);
        (new FailoverState)->getConnection()->transaction(function () use ($backend, $role, $at, $cause): void {
            $state = $this->states->recordFailure(
                logicalDisk: $this->mapping->logicalDisk,
                backend: $role,
                at: $at,
            );
            $failures = $role === BackendRole::Preferred
                ? $state->preferredConsecutiveFailures
                : $state->fallbackConsecutiveFailures;
            $confirmed = $cause === ProviderFailure::Unavailable
                || ($cause === ProviderFailure::Throttled
                    && $failures >= max(1, (int) config('resilient-storage.health.throttle_failure_threshold', 3)));

            if ($confirmed && $failures >= max(1, (int) config('resilient-storage.health.failure_threshold', 1))) {
                ProviderRecovery::suspend(logicalDisk: $this->mapping->logicalDisk, backend: $backend, at: $at);
            }
        }, 3);
    }

    private function markPending(string $uuid, ?string $error, bool $throttled = false): void
    {
        $availableAt = CarbonImmutable::now();
        if ($throttled) {
            $availableAt = $availableAt->addSeconds(max(1, (int) config('resilient-storage.retry_backoff.0', 10)));
        }

        $pending = $this->outbox->markPending(
            uuid: $uuid,
            sanitizedError: $error,
            availableAt: $availableAt,
        );

        if ($pending) {
            $this->pendingDispatches[] = $uuid;
        }
    }

    private function withIdentityMetadata(Config $config, StorageMutation $mutation): Config
    {
        $metadata = $config->get('Metadata', []);
        $metadata = is_array($metadata) ? $metadata : [];

        return $config->withSetting('Metadata', [...$metadata, ...$mutation->identityMetadata()]);
    }

    private const array PRESERVED_HEADERS = ['CacheControl', 'ContentDisposition', 'ContentEncoding', 'ContentLanguage'];

    private function withDeclaredMetadata(Config $config, string $path): Config
    {
        $declared = $this->outbox->declaredObjectMetadata($this->mapping->logicalDisk, $path);
        foreach (self::PRESERVED_HEADERS as $name) {
            $value = $declared['headers'][$name] ?? null;
            if (is_string($value) && $config->get($name) === null) {
                $config = $config->withSetting($name, $value);
            }
        }
        $metadata = $declared['metadata'] ?? null;

        return $config->get('Metadata') === null && is_array($metadata) && $metadata !== []
            ? $config->withSetting('Metadata', $metadata)
            : $config;
    }

    /** @return array<string, mixed> */
    private function durableMetadata(Config $config): array
    {
        $headers = [];
        foreach (self::PRESERVED_HEADERS as $name) {
            $value = $config->get($name);
            if (is_string($value) && $value !== '') {
                $headers[$name] = $value;
            }
        }
        $metadata = $config->get('Metadata', []);
        $metadata = is_array($metadata)
            ? array_filter($metadata, fn (mixed $value, mixed $key): bool => is_string($key)
                && $key !== ''
                && (is_scalar($value) || $value === null), ARRAY_FILTER_USE_BOTH)
            : [];

        return array_filter([
            'visibility' => $config->get(Config::OPTION_VISIBILITY),
            'mime_type' => $config->get('mimetype'),
            'content_type' => $config->get('ContentType'),
            'headers' => $headers === [] ? null : $headers,
            'metadata' => $metadata === [] ? null : $metadata,
        ], fn (mixed $value): bool => $value !== null && $value !== '');
    }

    /**
     * @template T
     *
     * @param  Closure(): T  $callback
     * @return T
     */
    private function withMutationLock(Closure $callback): mixed
    {
        $store = config('resilient-storage.locks.store');
        $repository = $this->cache->store(is_string($store) && $store !== '' ? $store : null);
        $lockProvider = $repository instanceof CacheRepository ? $repository->getStore() : null;

        if (! $lockProvider instanceof LockProvider) {
            throw new InvalidStorageConfigurationException('The configured cache store must support atomic locks.');
        }

        $ttl = max(1, (int) config('resilient-storage.locks.ttl_seconds', 420));
        $wait = max(0, (int) config('resilient-storage.locks.wait_seconds', 5));

        try {
            $lock = $lockProvider->lock(LogicalDiskMutationLock::key($this->mapping->logicalDisk), $ttl);
            $lockDeadline = $this->now() + $ttl;

            if (! $lock instanceof CacheLock) {
                throw new InvalidStorageConfigurationException('The configured cache lock cannot verify lock ownership.');
            }

            $result = $lock->block($wait, function () use ($callback, $lock, $lockDeadline): mixed {
                $this->activeMutationLock = $lock;
                $this->activeMutationDeadline = $lockDeadline;

                try {
                    return $callback();
                } finally {
                    $this->activeMutationLock = null;
                    $this->activeMutationDeadline = null;
                }
            });

            foreach (array_splice($this->pendingDispatches, 0) as $uuid) {
                $this->jobs?->dispatchReplication($uuid);
            }

            return $result;
        } catch (LockTimeoutException $exception) {
            throw new StorageObjectLockTimeoutException(
                "Timed out pausing mutations for logical disk [{$this->mapping->logicalDisk}].",
                previous: $exception,
            );
        } finally {
            $this->pendingDispatches = [];
        }
    }

    private function assertMutationLockOwnership(): void
    {
        if (! $this->activeMutationLock?->isOwnedByCurrentProcess()) {
            throw new StorageObjectLockTimeoutException(
                "Mutation lock ownership was lost for logical disk [{$this->mapping->logicalDisk}].",
            );
        }
    }

    private function assertMutationLockBudget(int $seconds): void
    {
        $this->assertMutationLockOwnership();

        if ($this->activeMutationDeadline === null || $this->now() + $seconds >= $this->activeMutationDeadline) {
            throw new StorageObjectLockTimeoutException(
                "The mutation lock has insufficient time remaining for logical disk [{$this->mapping->logicalDisk}].",
            );
        }
    }

    private function now(): float
    {
        return ($this->clock)();
    }
}
