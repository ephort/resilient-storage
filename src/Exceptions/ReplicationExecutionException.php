<?php

namespace Ephort\ResilientStorage\Exceptions;

use Ephort\ResilientStorage\Enums\ProviderFailure;
use RuntimeException;

final class ReplicationExecutionException extends RuntimeException
{
    public function __construct(
        string $message,
        public readonly bool $retryable,
        public readonly bool $unavailable = false,
        public readonly ?string $unavailableBackend = null,
        public readonly ?ProviderFailure $cause = null,
    ) {
        parent::__construct($message);
    }
}
