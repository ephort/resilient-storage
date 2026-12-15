<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;

/**
 * Build package-owned S3 adapters without changing Laravel's named disks.
 *
 * Non-S3 adapters retain their existing explicit timeout/executor contract.
 */
final readonly class PhysicalDiskFactory
{
    public function __construct(private FilesystemManager $filesystems) {}

    /** @param array<string, mixed> $configuration */
    public static function assertSupportedOptions(string $disk, array $configuration): void
    {
        // Laravel applies these wrappers above the raw adapter used by the coordinator.
        if (($configuration['prefix'] ?? '') !== '') {
            throw new InvalidStorageConfigurationException("Physical disk [{$disk}] cannot use [prefix]; use a dedicated writable disk without path wrapping.");
        }

        if ($configuration['read-only'] ?? false) {
            throw new InvalidStorageConfigurationException("Physical disk [{$disk}] cannot be [read-only]; replication requires writable storage.");
        }
    }

    /** @return array<string, mixed> */
    public function configuration(string $disk): array
    {
        $configuration = config("filesystems.disks.{$disk}");

        if (! is_array($configuration)) {
            throw new InvalidStorageConfigurationException("Physical disk [{$disk}] is not configured.");
        }

        self::assertSupportedOptions($disk, $configuration);

        if (($configuration['driver'] ?? null) !== 's3') {
            return $configuration;
        }

        $timeout = config('resilient-storage.standby.timeout');
        $connectTimeout = config('resilient-storage.timeouts.connection');
        $http = $configuration['http'] ?? [];
        $options = $configuration['options'] ?? [];

        if (! is_int($timeout) || $timeout <= 0 || ! is_int($connectTimeout) || $connectTimeout <= 0) {
            throw new InvalidStorageConfigurationException('S3 request and connection timeouts must be positive integers in resilient-storage configuration.');
        }

        if (! is_array($http) || ! is_array($options)) {
            throw new InvalidStorageConfigurationException("S3 disk [{$disk}] HTTP settings and filesystem options must be arrays.");
        }

        $configuration['throw'] = true;
        $configuration['retries'] = 0;
        $configuration['http'] = array_replace($http, [
            'timeout' => $timeout,
            'connect_timeout' => min($connectTimeout, $timeout),
        ]);

        $visibility = new BackendVisibilityConfiguration;
        if ($visibility->forDisk($disk) === VisibilityStrategy::BucketPolicyManaged) {
            // Named disks may serve unrelated public/ACL-based callers. Do not
            // inherit those per-object defaults into the private policy profile.
            unset($configuration['visibility'], $configuration['directory_visibility']);
            unset($options['visibility'], $options['directory_visibility'], $options['ACL']);
            $configuration['options'] = $options;
        }

        return $configuration;
    }

    public function disk(string $disk): FilesystemAdapter
    {
        $adapter = config("filesystems.disks.{$disk}.driver") === 's3'
            ? $this->filesystems->build($this->configuration($disk))
            : $this->filesystems->disk($disk);

        if (! $adapter instanceof FilesystemAdapter) {
            throw new InvalidStorageConfigurationException("Physical disk [{$disk}] must expose a Laravel Flysystem adapter.");
        }

        return $adapter;
    }
}
