<?php

namespace Ephort\ResilientStorage\Events;

use Ephort\ResilientStorage\Enums\BackendRole;

final readonly class StorageAuthenticationFailed
{
    /** @param array<string, bool|float|int|string|null> $context */
    public function __construct(
        public string $logicalDisk,
        public BackendRole $backendRole,
        public int $epoch,
        public ?string $operationUuid,
        public array $context,
    ) {}
}
