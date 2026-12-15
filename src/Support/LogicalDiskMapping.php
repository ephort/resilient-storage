<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;

final readonly class LogicalDiskMapping
{
    private function __construct(
        public string $logicalDisk,
        public string $preferredBackend,
        public string $fallbackBackend,
        public bool $automaticFailover,
        public bool $automaticFailback,
    ) {}

    public static function fromConfig(string $logicalDisk): self
    {
        $configuration = config("filesystems.disks.{$logicalDisk}");

        if (! is_array($configuration)) {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$logicalDisk}] is not configured.");
        }

        $mapping = self::fromArray($logicalDisk, $configuration);
        self::validatePhysicalBackend(logicalDisk: $logicalDisk, backend: $mapping->preferredBackend);
        self::validatePhysicalBackend(logicalDisk: $logicalDisk, backend: $mapping->fallbackBackend);

        return $mapping;
    }

    /** @param array<string, mixed> $configuration */
    public static function fromArray(string $logicalDisk, array $configuration): self
    {
        $driver = $configuration['driver'] ?? null;
        $preferred = $configuration['preferred'] ?? null;
        $fallback = $configuration['fallback'] ?? null;
        $automaticFailover = $configuration['automatic_failover'] ?? config('resilient-storage.automatic_failover', false);
        $automaticFailback = $configuration['automatic_failback'] ?? config('resilient-storage.automatic_failback', false);

        if ($logicalDisk === '' || strlen($logicalDisk) > 255 || $driver !== 'resilient') {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$logicalDisk}] must use the resilient driver.");
        }

        if (! is_string($preferred) || $preferred === '' || strlen($preferred) > 255
            || ! is_string($fallback) || $fallback === '' || strlen($fallback) > 255) {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$logicalDisk}] requires preferred and fallback disks.");
        }

        if ($preferred === $fallback || $logicalDisk === $preferred || $logicalDisk === $fallback) {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$logicalDisk}] has a recursive or identical backend mapping.");
        }

        if (! is_bool($automaticFailover) || ! is_bool($automaticFailback)) {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$logicalDisk}] requires boolean failover policies.");
        }

        return new self(
            logicalDisk: $logicalDisk,
            preferredBackend: $preferred,
            fallbackBackend: $fallback,
            automaticFailover: $automaticFailover,
            automaticFailback: $automaticFailback,
        );
    }

    public function backend(BackendRole $role): string
    {
        return $role === BackendRole::Preferred ? $this->preferredBackend : $this->fallbackBackend;
    }

    public function roleOf(string $backend): BackendRole
    {
        return match ($backend) {
            $this->preferredBackend => BackendRole::Preferred,
            $this->fallbackBackend => BackendRole::Fallback,
            default => throw new InvalidLogicalDiskMappingException("Backend [{$backend}] does not belong to [{$this->logicalDisk}]."),
        };
    }

    public function oppositeOf(string $backend): string
    {
        return $this->backend($this->roleOf($backend) === BackendRole::Preferred
            ? BackendRole::Fallback
            : BackendRole::Preferred);
    }

    private static function validatePhysicalBackend(string $logicalDisk, string $backend): void
    {
        $configuration = config("filesystems.disks.{$backend}");
        $driver = is_array($configuration) ? ($configuration['driver'] ?? null) : null;

        if (! is_array($configuration) || ! is_string($driver) || $driver === '' || $driver === 'resilient') {
            throw new InvalidLogicalDiskMappingException("Backend [{$backend}] for [{$logicalDisk}] must be a configured physical disk.");
        }

        PhysicalDiskFactory::assertSupportedOptions($backend, $configuration);
    }
}
