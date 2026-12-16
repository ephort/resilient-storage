<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Replication\RcloneRemoteConfiguration;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use RuntimeException;
use Throwable;

final readonly class AdoptionLayout
{
    public LogicalDiskMapping $mapping;

    public RcloneRemoteConfiguration $source;

    public RcloneRemoteConfiguration $target;

    public int $maxSize;

    public string $fingerprint;

    public string $namespaceFingerprint;

    public bool $writesEnabled;

    public function __construct(string $disk, RcloneConfigurationFactory $remotes)
    {
        $this->mapping = LogicalDiskMapping::fromConfig($disk);
        $this->source = $remotes->forDisk($this->mapping->preferredBackend, 'primary');
        $this->target = $remotes->forDisk($this->mapping->fallbackBackend, 'fallback');
        $size = config('resilient-storage.spool.max_object_size');
        if (! is_int($size) || $size < 1 || $this->source->bucket === $this->target->bucket
            || $this->source->fixedVisibility !== 'private' || $this->target->fixedVisibility !== 'private') {
            throw new RuntimeException('Unsupported adoption layout.');
        }
        $this->maxSize = $size;
        // Pin interpretation and physical namespaces, but allow credential rotation.
        $policies = config('resilient-storage.adoption.backends', []);
        $this->writesEnabled = is_array($policies)
            && ($policies[$this->source->disk] ?? null) === 'conditional-metadata'
            && ($policies[$this->target->disk] ?? null) === 'create-only';
        $identity = [$disk];
        foreach ([$this->source, $this->target] as $remote) {
            $root = config("filesystems.disks.{$remote->disk}.root") ?? '';
            if (self::relativeRoot($root) !== $remote->root) {
                throw new RuntimeException('Adoption requires normalized relative S3 roots.');
            }
            $prefix = 'RCLONE_CONFIG_'.strtoupper($remote->name).'_';
            $identity[] = [$remote->disk, $remote->bucket, $remote->root, $remote->visibilityStrategy,
                $remote->environment[$prefix.'REGION'], $remote->environment[$prefix.'ENDPOINT'] ?? null,
                $remote->environment[$prefix.'FORCE_PATH_STYLE'] ?? null];
        }
        // Automatic failback must still verify the same buckets after temporary write policies are removed.
        $this->namespaceFingerprint = hash('sha256', json_encode($identity, JSON_THROW_ON_ERROR));
        $this->fingerprint = hash('sha256', json_encode(['conditional-metadata-v1', $this->writesEnabled,
            $size, $this->namespaceFingerprint], JSON_THROW_ON_ERROR));
    }

    /** Preserve significant spaces; reject roots interpreted differently by Flysystem and rclone. */
    private static function relativeRoot(mixed $root): ?string
    {
        if (! is_string($root) || str_starts_with($root, '/')) {
            return null;
        }
        $root = rtrim($root, '/');

        return $root === '' || S3BucketReader::validPath($root) ? $root : null;
    }

    /** A disk name alone cannot identify the storage whose history was verified. */
    public static function matchesNamespace(string $disk, ?string $fingerprint): bool
    {
        if ($fingerprint === null) {
            return true;
        }
        try {
            $layout = new self($disk, app(RcloneConfigurationFactory::class));
            $layout->assertExclusive();

            return $layout->namespaceFingerprint === $fingerprint;
        } catch (Throwable) {
            return false;
        }
    }

    /** A second logical disk would bypass this disk's freeze and generation history. */
    public function assertExclusive(): void
    {
        $disks = config('filesystems.disks');
        if (! is_array($disks)) {
            throw new RuntimeException('Invalid disk configuration.');
        }
        foreach ($disks as $name => $disk) {
            if ($name === $this->mapping->logicalDisk || ! is_array($disk) || ($disk['driver'] ?? null) !== 'resilient') {
                continue;
            }
            foreach (['preferred', 'fallback'] as $role) {
                $backend = $disk[$role] ?? null;
                $physical = is_string($backend) ? ($disks[$backend] ?? null) : null;
                if (! is_array($physical) || ($physical['driver'] ?? null) !== 's3') {
                    continue;
                }
                foreach ([$this->source, $this->target] as $remote) {
                    if (trim((string) ($physical['bucket'] ?? '')) !== $remote->bucket) {
                        continue;
                    }
                    $root = self::relativeRoot($physical['root'] ?? '');
                    if ($root === null || $root === '' || $remote->root === '' || str_starts_with($root.'/', $remote->root.'/')
                        || str_starts_with($remote->root.'/', $root.'/')) {
                        throw new RuntimeException('Another logical disk overlaps the adoption namespace.');
                    }
                }
            }
        }
    }

    public function accepts(string $path, ListedObject $object): bool
    {
        if (! $object->hasCondition() || $object->size > $this->maxSize || ! S3BucketReader::validPath($path)) {
            return false;
        }
        foreach ([$this->source, $this->target] as $remote) {
            if (strlen($remote->root === '' ? $path : $remote->root.'/'.$path) > 1024) {
                return false;
            }
        }

        return true;
    }
}
