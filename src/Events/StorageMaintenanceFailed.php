<?php

namespace Ephort\ResilientStorage\Events;

/** @internal Queue-level maintenance signal; not part of the stable extension contract. */
final readonly class StorageMaintenanceFailed
{
    public function __construct(
        public string $job,
        public string $logicalDisk,
        public ?int $expectedEpoch,
        public string $reason,
    ) {}
}
