<?php

namespace Ephort\ResilientStorage\State;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Models\FailoverState;

final readonly class StorageState
{
    public function __construct(
        public string $logicalDisk,
        public string $preferredBackend,
        public ?string $fallbackBackend,
        public string $activeBackend,
        public RecoveryPhase $recoveryPhase,
        public int $epoch,
        public bool $fallbackReady,
        public int $preferredConsecutiveSuccesses,
        public int $preferredConsecutiveFailures,
        public int $fallbackConsecutiveSuccesses,
        public int $fallbackConsecutiveFailures,
        public ?CarbonImmutable $preferredLastSuccessAt,
        public ?CarbonImmutable $preferredLastFailureAt,
        public ?CarbonImmutable $fallbackLastSuccessAt,
        public ?CarbonImmutable $fallbackLastFailureAt,
        public ?CarbonImmutable $preferredCircuitOpenUntil,
        public ?CarbonImmutable $fallbackCircuitOpenUntil,
        public ?int $lastVerifiedEpoch,
        public ?CarbonImmutable $lastVerifiedAt,
        public ?CarbonImmutable $recoveryStartedAt,
        public ?string $adoptionUuid = null,
        public ?string $adoptedNamespace = null,
    ) {}

    public static function fromModel(FailoverState $state): self
    {
        return new self(
            logicalDisk: $state->logical_disk,
            preferredBackend: $state->preferred_backend,
            fallbackBackend: $state->fallback_backend,
            activeBackend: $state->active_backend,
            recoveryPhase: $state->recovery_phase,
            epoch: $state->epoch,
            fallbackReady: $state->fallback_ready,
            preferredConsecutiveSuccesses: $state->preferred_consecutive_successes,
            preferredConsecutiveFailures: $state->preferred_consecutive_failures,
            fallbackConsecutiveSuccesses: $state->fallback_consecutive_successes,
            fallbackConsecutiveFailures: $state->fallback_consecutive_failures,
            preferredLastSuccessAt: $state->preferred_last_success_at?->toImmutable(),
            preferredLastFailureAt: $state->preferred_last_failure_at?->toImmutable(),
            fallbackLastSuccessAt: $state->fallback_last_success_at?->toImmutable(),
            fallbackLastFailureAt: $state->fallback_last_failure_at?->toImmutable(),
            preferredCircuitOpenUntil: $state->preferred_circuit_open_until?->toImmutable(),
            fallbackCircuitOpenUntil: $state->fallback_circuit_open_until?->toImmutable(),
            lastVerifiedEpoch: $state->last_verified_epoch,
            lastVerifiedAt: $state->last_verified_at?->toImmutable(),
            recoveryStartedAt: $state->recovery_started_at?->toImmutable(),
            adoptionUuid: $state->adoption_uuid ?? null,
            adoptedNamespace: $state->adopted_namespace ?? null,
        );
    }
}
