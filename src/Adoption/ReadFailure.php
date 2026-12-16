<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use RuntimeException;
use Throwable;

/** Retain outage evidence without carrying provider messages, keys or tokens. */
final class ReadFailure extends RuntimeException
{
    public readonly ProviderFailure $cause;

    public function __construct(string $message, Throwable $error, public readonly bool $incomplete = false)
    {
        parent::__construct($message);
        $this->cause = ProviderFailureClassifier::exception($error);
    }
}
