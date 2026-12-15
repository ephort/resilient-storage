<?php

namespace Ephort\ResilientStorage\Events;

use Ephort\ResilientStorage\Enums\BackendRole;

final readonly class StorageRecoveryStarted
{
    /** @param array<string, bool|float|int|string|null> $context */
    public function __construct(
        public string $logicalDisk,
        public BackendRole $backendRole,
        public int $epoch,
        public ?string $operationUuid = null,
        public array $context = [],
    ) {}
}
