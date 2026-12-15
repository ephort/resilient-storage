<?php

namespace Ephort\ResilientStorage\Health;

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Ephort\ResilientStorage\Support\ReservedStoragePath;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Str;
use Throwable;

final readonly class FilesystemStorageHealthProbe implements StorageHealthProbe
{
    public function __construct(
        private FilesystemManager $filesystems,
        private BackendVisibilityConfiguration $visibility = new BackendVisibilityConfiguration,
        private ?ReplicationExecutor $executor = null,
    ) {}

    public function probe(string $physicalDisk): HealthProbeResult
    {
        $prefix = ReservedStoragePath::healthProbePrefix();
        $path = $prefix.'/'.Str::uuid().'.probe';
        $contents = 'resilient-storage-capability-probe';
        $disk = null;

        try {
            $disk = (new PhysicalDiskFactory($this->filesystems))->disk($physicalDisk);
            $configuration = config("filesystems.disks.{$physicalDisk}", []);
            $usesS3 = is_array($configuration) && ($configuration['driver'] ?? null) === 's3';
            $usesObjectAcl = ! $usesS3
                || $this->visibility->forDisk($physicalDisk) === VisibilityStrategy::AclManaged;
            $expectedVisibility = $usesObjectAcl
                ? 'private'
                : $this->visibility->bucketPolicyVisibility($physicalDisk);
            $operationUuid = (string) Str::uuid();
            $checksum = hash('sha256', $contents);
            $options = [
                'Metadata' => [
                    'resilient-operation-uuid' => $operationUuid,
                    'resilient-generation' => '1',
                    'resilient-checksum' => $checksum,
                    'resilient-visibility' => $expectedVisibility,
                ],
            ];

            if ($usesObjectAcl) {
                $options['visibility'] = 'private';
            }
            if (! $disk->put($path, $contents, $options)) {
                return HealthProbeResult::unhealthy('Storage probe write failed.');
            }

            if ($disk->get($path) !== $contents) {
                return HealthProbeResult::unhealthy('Storage probe content verification failed.', cause: ProviderFailure::Permanent);
            }

            if ($usesObjectAcl && $disk->getVisibility($path) !== 'private') {
                return HealthProbeResult::unhealthy('Storage probe visibility verification failed.', cause: ProviderFailure::Permanent);
            }

            if ($usesS3) {
                $identity = $this->executor?->inspectObjectIdentity($physicalDisk, $path);

                if ($identity !== null && ! $identity->successful) {
                    return HealthProbeResult::unhealthy(
                        message: 'Storage probe metadata inspection failed.',
                        unavailable: $identity->unavailable,
                        cause: $identity->cause,
                    );
                }

                if ($identity === null
                    || ! $identity->matches($operationUuid, 1, $checksum)
                    || $identity->visibility !== $expectedVisibility) {
                    return HealthProbeResult::unhealthy('Storage probe metadata verification failed.', cause: ProviderFailure::Permanent);
                }
            }

            return ! $disk->delete($path) || $disk->exists($path)
                ? HealthProbeResult::unhealthy('Storage probe deletion verification failed.')
                : HealthProbeResult::healthy();
        } catch (Throwable $failure) {
            $cause = ProviderFailureClassifier::exception($failure);

            return HealthProbeResult::unhealthy(
                message: $failure::class,
                unavailable: $cause === ProviderFailure::Unavailable,
                cause: $cause,
            );
        } finally {
            try {
                $disk?->delete($path);
            } catch (Throwable) {
                // The observation already captures the failed capability; cleanup is best effort.
            }
        }
    }
}
