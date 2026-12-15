<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Enums\BackendFailureType;

final readonly class BackendFailure
{
    public function __construct(
        public BackendFailureType $type,
        public bool $retryable,
        public bool $mayFailOver,
        public bool $critical,
        public ?int $statusCode = null,
        public ?string $providerCode = null,
    ) {}
}
