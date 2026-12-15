<?php

namespace Ephort\ResilientStorage\Replication;

use Ephort\ResilientStorage\Enums\ProviderFailure;

final readonly class ObjectIdentityResult
{
    public bool $unavailable;

    public bool $retryable;

    public function __construct(
        public bool $successful,
        public bool $exists,
        public ?string $operationUuid,
        public ?int $generation,
        public ?string $checksum,
        public string $message,
        bool $retryable = false,
        public ?int $exitCode = null,
        public ?string $contentType = null,
        public ?string $visibility = null,
        /** @var array<string, string> */
        public array $metadata = [],
        bool $unavailable = false,
        public ?ProviderFailure $cause = null,
    ) {
        $this->unavailable = ! $successful && ($cause === null ? $unavailable : $cause === ProviderFailure::Unavailable);
        $this->retryable = $this->unavailable || ($retryable && $cause !== ProviderFailure::Permanent);
    }

    /** @param array<string, string> $metadata */
    public static function found(
        ?string $operationUuid,
        ?int $generation,
        ?string $checksum,
        ?string $contentType = null,
        ?string $visibility = null,
        array $metadata = [],
    ): self {
        return new self(
            successful: true,
            exists: true,
            operationUuid: $operationUuid,
            generation: $generation,
            checksum: $checksum,
            message: 'Object identity inspected.',
            contentType: $contentType,
            visibility: $visibility,
            metadata: $metadata,
        );
    }

    public static function absent(): self
    {
        return new self(
            successful: true,
            exists: false,
            operationUuid: null,
            generation: null,
            checksum: null,
            message: 'Object is absent.',
        );
    }

    public static function failure(
        string $message,
        bool $retryable = false,
        ?int $exitCode = null,
        bool $unavailable = false,
        ?ProviderFailure $cause = null,
    ): self {
        return new self(
            successful: false,
            exists: false,
            operationUuid: null,
            generation: null,
            checksum: null,
            message: $message,
            retryable: $retryable,
            exitCode: $exitCode,
            unavailable: $unavailable,
            cause: $cause,
        );
    }

    public function matches(string $operationUuid, int $generation, string $checksum): bool
    {
        return $this->successful
            && $this->exists
            && $this->operationUuid === $operationUuid
            && $this->generation === $generation
            && $this->checksum === $checksum;
    }
}
