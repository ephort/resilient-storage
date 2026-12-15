<?php

namespace Ephort\ResilientStorage\Replication;

use Ephort\ResilientStorage\Enums\ProviderFailure;

final readonly class ReplicationResult
{
    public bool $unavailable;

    public bool $retryable;

    public function __construct(
        public bool $successful,
        bool $retryable,
        public string $message,
        public ?int $exitCode = null,
        bool $unavailable = false,
        /** Null on an unavailable two-ended transfer: probe before assigning a role. */
        public ?string $unavailableBackend = null,
        public ?ProviderFailure $cause = null,
        public ?string $affectedBackend = null,
    ) {
        $this->unavailable = ! $successful && ($cause === null ? $unavailable : $cause === ProviderFailure::Unavailable);
        $this->retryable = $this->unavailable || ($retryable && $cause !== ProviderFailure::Permanent);
    }

    public static function success(string $message): self
    {
        return new self(
            successful: true,
            retryable: false,
            message: $message,
            exitCode: 0,
        );
    }

    public static function failure(
        string $message,
        bool $retryable,
        ?int $exitCode = null,
        bool $unavailable = false,
        ?string $unavailableBackend = null,
        ?ProviderFailure $cause = null,
        ?string $affectedBackend = null,
    ): self {
        return new self(
            successful: false,
            retryable: $retryable,
            message: $message,
            exitCode: $exitCode,
            unavailable: $unavailable,
            unavailableBackend: $unavailableBackend,
            cause: $cause,
            affectedBackend: $affectedBackend,
        );
    }
}
