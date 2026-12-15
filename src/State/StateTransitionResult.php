<?php

namespace Ephort\ResilientStorage\State;

use Ephort\ResilientStorage\Enums\StateTransitionOutcome;

final readonly class StateTransitionResult
{
    public function __construct(
        public StateTransitionOutcome $outcome,
        public StorageState $state,
    ) {}

    public function applied(): bool
    {
        return $this->outcome === StateTransitionOutcome::Applied;
    }
}
