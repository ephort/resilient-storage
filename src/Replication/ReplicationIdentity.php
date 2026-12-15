<?php

namespace Ephort\ResilientStorage\Replication;

use InvalidArgumentException;

final readonly class ReplicationIdentity
{
    /** @param array<string, bool|float|int|string|null> $metadata */
    public function __construct(
        public int $generation,
        public string $checksum,
        public ?string $contentType = null,
        public ?string $visibility = null,
        public array $metadata = [],
        public ?string $operationUuid = null,
    ) {
        if ($this->generation < 1) {
            throw new InvalidArgumentException('A replication generation must be at least 1.');
        }

        if (preg_match('/^[a-f0-9]{64}$/', $this->checksum) !== 1) {
            throw new InvalidArgumentException('A replication identity requires a lowercase SHA-256 checksum.');
        }

        if (! in_array($this->visibility, [null, 'public', 'private'], true)) {
            throw new InvalidArgumentException('Replication visibility must be public, private, or null.');
        }

        if ($this->operationUuid !== null && $this->operationUuid === '') {
            throw new InvalidArgumentException('Replication operation UUID cannot be empty.');
        }
    }
}
