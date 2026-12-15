<?php

namespace Ephort\ResilientStorage\Support;

use Carbon\CarbonImmutable;

final readonly class OperationLease
{
    public function __construct(
        public string $operationUuid,
        public string $token,
        public int $generation,
        public int $attempt,
        public CarbonImmutable $expiresAt,
        public int $executionAttempt = 1,
    ) {}
}
