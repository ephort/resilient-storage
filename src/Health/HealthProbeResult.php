<?php

namespace Ephort\ResilientStorage\Health;

use Ephort\ResilientStorage\Enums\ProviderFailure;

final readonly class HealthProbeResult
{
    public bool $unavailable;

    public function __construct(
        public bool $healthy,
        public string $message,
        bool $unavailable = false,
        public ?ProviderFailure $cause = null,
    ) {
        $this->unavailable = ! $healthy && ($cause === null ? $unavailable : $cause === ProviderFailure::Unavailable);
    }

    public static function healthy(): self
    {
        return new self(healthy: true, message: 'Storage capability probe passed.');
    }

    public static function unhealthy(
        string $message,
        bool $unavailable = false,
        ?ProviderFailure $cause = null,
    ): self {
        return new self(healthy: false, message: $message, unavailable: $unavailable, cause: $cause);
    }
}
