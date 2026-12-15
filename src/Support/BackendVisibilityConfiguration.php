<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;

final class BackendVisibilityConfiguration
{
    public function forDisk(string $physicalDisk): VisibilityStrategy
    {
        $configuration = $this->configuration($physicalDisk);

        if (! is_array($configuration)) {
            throw new InvalidStorageConfigurationException("Physical disk [{$physicalDisk}] requires an explicit visibility strategy.");
        }

        $strategy = VisibilityStrategy::tryFrom(is_string($configuration['strategy'] ?? null) ? $configuration['strategy'] : '');

        if ($strategy === null) {
            throw new InvalidStorageConfigurationException("Physical disk [{$physicalDisk}] has an invalid visibility strategy.");
        }

        if ($strategy === VisibilityStrategy::AclManaged && ($configuration['object_acl_supported'] ?? null) !== true) {
            throw new InvalidStorageConfigurationException("ACL-managed visibility requires explicit object ACL support for physical disk [{$physicalDisk}].");
        }

        if ($strategy === VisibilityStrategy::BucketPolicyManaged) {
            $this->bucketPolicyVisibility($physicalDisk);
        }

        return $strategy;
    }

    public function bucketPolicyVisibility(string $physicalDisk): string
    {
        $visibility = $this->configuration($physicalDisk)['visibility'] ?? null;

        if (! in_array($visibility, ['private', 'public'], true)) {
            throw new InvalidStorageConfigurationException("Bucket-policy-managed physical disk [{$physicalDisk}] requires a public or private visibility.");
        }

        return $visibility;
    }

    /** @return array<string, mixed>|null */
    private function configuration(string $physicalDisk): ?array
    {
        $key = "resilient-storage.visibility.backends.{$physicalDisk}";
        $configuration = config($key);

        if (config()->has($key)) {
            if (! is_array($configuration)) {
                throw new InvalidStorageConfigurationException("Physical disk [{$physicalDisk}] requires an explicit visibility strategy.");
            }

            return $configuration;
        }

        // The standard profile is a declaration, not discovery of bucket policy.
        // Public buckets and ACL-based providers must explicitly override it.
        return config("filesystems.disks.{$physicalDisk}.driver") === 's3'
            ? ['strategy' => 'bucket-policy-managed', 'object_acl_supported' => false, 'visibility' => 'private']
            : null;
    }
}
