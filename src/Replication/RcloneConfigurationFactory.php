<?php

namespace Ephort\ResilientStorage\Replication;

use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidRcloneConfigurationException;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;

final class RcloneConfigurationFactory
{
    public function __construct(
        private readonly BackendVisibilityConfiguration $visibility = new BackendVisibilityConfiguration,
    ) {}

    public function forDisk(string $disk, string $remoteName): RcloneRemoteConfiguration
    {
        if (preg_match('/^[a-z][a-z0-9_]*$/', $remoteName) !== 1) {
            throw new InvalidRcloneConfigurationException("Invalid rclone remote name [{$remoteName}].");
        }

        $configuration = config("filesystems.disks.{$disk}");

        if (! is_array($configuration)) {
            throw new InvalidRcloneConfigurationException("Rclone disk [{$disk}] is not configured.");
        }

        if (($configuration['driver'] ?? null) !== 's3') {
            throw new InvalidRcloneConfigurationException("Rclone disk [{$disk}] must use the S3 driver.");
        }

        PhysicalDiskFactory::assertSupportedOptions($disk, $configuration);

        $bucket = $this->requiredString($configuration, 'bucket', $disk);
        $key = $this->optionalString($configuration, 'key', $disk);
        $secret = $this->optionalString($configuration, 'secret', $disk);

        if (($key === null) !== ($secret === null)) {
            throw new InvalidRcloneConfigurationException("Rclone disk [{$disk}] must configure both key and secret.");
        }

        $endpoint = $this->optionalString($configuration, 'endpoint', $disk);
        $region = $this->optionalString($configuration, 'region', $disk) ?? 'us-east-1';
        $token = $this->optionalString($configuration, 'token', $disk);
        $root = trim($this->optionalString($configuration, 'root', $disk) ?? '', '/');
        $prefix = 'RCLONE_CONFIG_'.strtoupper($remoteName).'_';
        $environment = [
            $prefix.'TYPE' => 's3',
            $prefix.'PROVIDER' => $endpoint === null ? 'AWS' : 'Other',
            $prefix.'REGION' => $region,
            $prefix.'NO_CHECK_BUCKET' => 'true',
        ];

        if ($key !== null && $secret !== null) {
            $environment[$prefix.'ACCESS_KEY_ID'] = $key;
            $environment[$prefix.'SECRET_ACCESS_KEY'] = $secret;
        } else {
            $environment[$prefix.'ENV_AUTH'] = 'true';
        }

        if ($token !== null) {
            $environment[$prefix.'SESSION_TOKEN'] = $token;
        }

        if ($endpoint !== null) {
            $environment[$prefix.'ENDPOINT'] = $endpoint;
        }

        if (($configuration['use_path_style_endpoint'] ?? false) === true) {
            $environment[$prefix.'FORCE_PATH_STYLE'] = 'true';
        }

        $visibilityStrategy = $this->visibility->forDisk($disk);

        return new RcloneRemoteConfiguration(
            disk: $disk,
            name: $remoteName,
            bucket: $bucket,
            root: $root,
            visibilityStrategy: $visibilityStrategy,
            fixedVisibility: $visibilityStrategy === VisibilityStrategy::BucketPolicyManaged
                ? $this->visibility->bucketPolicyVisibility($disk)
                : null,
            environment: $environment,
            sensitiveValues: array_values(array_filter(
                [$key, $secret, $token],
                fn (?string $value): bool => $value !== null && $value !== '',
            )),
        );
    }

    /** @param array<string, mixed> $configuration */
    private function requiredString(array $configuration, string $key, string $disk): string
    {
        $value = $this->optionalString($configuration, $key, $disk);

        if ($value === null) {
            throw new InvalidRcloneConfigurationException("Rclone disk [{$disk}] requires a non-empty {$key}.");
        }

        return $value;
    }

    /** @param array<string, mixed> $configuration */
    private function optionalString(array $configuration, string $key, string $disk): ?string
    {
        $value = $configuration[$key] ?? null;

        if ($value === null) {
            return null;
        }

        if (! is_string($value) || $value === '') {
            throw new InvalidRcloneConfigurationException("Rclone disk [{$disk}] has an invalid {$key}.");
        }

        return $value;
    }
}
