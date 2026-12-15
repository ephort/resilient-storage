<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;

final readonly class StorageMutation
{
    /** @param array<string, mixed> $objectMetadata */
    public function __construct(
        public string $operationUuid,
        public string $logicalDisk,
        public string $path,
        public string $pathHash,
        public int $generation,
        public int $stateEpoch,
        public ReplicationOperationType $operationType,
        public DesiredObjectState $desiredState,
        public string $initialBackend,
        public string $initialTargetBackend,
        public ?string $checksum,
        public array $objectMetadata,
    ) {}

    /** @return array<string, int|string> */
    public function identityMetadata(): array
    {
        return array_filter([
            'resilient-operation-uuid' => $this->operationUuid,
            'resilient-generation' => $this->generation,
            'resilient-checksum' => $this->checksum,
            'resilient-visibility' => $this->objectMetadata['visibility'] ?? null,
        ], fn (int|string|null $value): bool => $value !== null);
    }
}
