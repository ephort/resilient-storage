<?php

namespace Ephort\ResilientStorage\State;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Exceptions\LogicalDiskNotInitializedException;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Illuminate\Database\Connection;
use Illuminate\Database\DatabaseManager;

final class StorageStateManager
{
    public function __construct(private readonly DatabaseManager $database) {}

    public function initialize(LogicalDiskMapping $mapping): StorageState
    {
        return $this->connection()->transaction(function () use ($mapping): StorageState {
            FailoverState::query()->createOrFirst(
                ['logical_disk' => $mapping->logicalDisk],
                [
                    'preferred_backend' => $mapping->preferredBackend,
                    'fallback_backend' => $mapping->fallbackBackend,
                    'active_backend' => $mapping->preferredBackend,
                ],
            );

            $state = $this->lockedState($mapping->logicalDisk);

            if ($state->fallback_backend === null && ! $state->fallback_ready) {
                $state->fallback_backend = $mapping->fallbackBackend;
                $state->save();
            }

            $this->validateMapping($state, $mapping);

            return StorageState::fromModel($state);
        }, 3);
    }

    public function current(string $logicalDisk): StorageState
    {
        $state = FailoverState::query()->useWritePdo()->where('logical_disk', $logicalDisk)->first();

        if (! $state instanceof FailoverState) {
            throw new LogicalDiskNotInitializedException("Logical disk [{$logicalDisk}] is not initialized.");
        }

        return StorageState::fromModel($state);
    }

    public function recordSuccess(string $logicalDisk, BackendRole $backend, CarbonImmutable $at): StorageState
    {
        return $this->recordObservation(
            logicalDisk: $logicalDisk,
            backend: $backend,
            successful: true,
            at: $at,
        );
    }

    public function recordFailure(string $logicalDisk, BackendRole $backend, CarbonImmutable $at): StorageState
    {
        return $this->recordObservation(
            logicalDisk: $logicalDisk,
            backend: $backend,
            successful: false,
            at: $at,
        );
    }

    public function isCircuitOpen(string $logicalDisk, BackendRole $backend, CarbonImmutable $at): bool
    {
        $state = $this->current($logicalDisk);
        $openUntil = $backend === BackendRole::Preferred
            ? $state->preferredCircuitOpenUntil
            : $state->fallbackCircuitOpenUntil;

        return $openUntil?->isAfter($at) ?? false;
    }

    /** Reserve one monitor slot per role. No database lock spans provider I/O. */
    public function reserveProbe(
        LogicalDiskMapping $mapping,
        BackendRole $role,
        CarbonImmutable $at,
        ?CarbonImmutable $scheduledAt = null,
    ): bool {
        return $this->connection()->transaction(function () use ($mapping, $role, $at, $scheduledAt): bool {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);
            $prefix = $role->value;
            $previous = $state->{"{$prefix}_probe_started_at"};
            $timeout = (int) config('resilient-storage.timeouts.health_job', 1020);
            if ($previous !== null && ($previous->greaterThanOrEqualTo(($scheduledAt ?? $at)->startOfMinute())
                || $previous->greaterThanOrEqualTo($at->startOfMinute())
                || ($state->{"{$prefix}_probing"} && $previous->addSeconds($timeout)->isAfter($at)))) {
                return false;
            }

            $state->{"{$prefix}_probe_started_at"} = $at;
            $state->{"{$prefix}_probing"} = true;
            $state->save();

            return true;
        }, 3);
    }

    public function finishProbe(
        LogicalDiskMapping $mapping,
        BackendRole $role,
        CarbonImmutable $started,
        HealthProbeResult $result,
    ): void {
        $this->connection()->transaction(function () use ($mapping, $role, $started, $result): void {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);
            $prefix = $role->value;
            if (! $state->{"{$prefix}_probing"} || ! $state->{"{$prefix}_probe_started_at"}?->equalTo($started)) {
                return;
            }

            $state->{"{$prefix}_probing"} = false;
            $at = CarbonImmutable::now();
            if ($at->isBefore($started)
                || $state->{"{$prefix}_last_outage_at"}?->greaterThanOrEqualTo($started)
                || $state->{"{$prefix}_last_failure_at"}?->greaterThanOrEqualTo($started)
                || $state->{"{$prefix}_last_probe_at"}?->greaterThanOrEqualTo($started)) {
                $state->save();

                return;
            }

            if ($result->healthy && $at->isAfter($started->addSeconds(ProviderRecovery::maxGap()))) {
                ProviderRecovery::reset($state, $role);
                $state->save();

                return;
            }

            if ($result->healthy) {
                ProviderRecovery::successfulProbe(state: $state, role: $role, started: $started, at: $at);
            } elseif ($result->unavailable || ! $state->{"{$prefix}_last_success_at"}?->isAfter($at)) {
                $state->{"{$prefix}_last_probe_at"} = $at;
                $throttled = $result->cause === ProviderFailure::Throttled
                    && (int) config('resilient-storage.health.throttle_failure_threshold', 3) <= $state->{"{$prefix}_consecutive_failures"} + 1;
                if ($result->unavailable || $throttled) {
                    ProviderRecovery::outage(state: $state, role: $role, at: $at);
                }
            } else {
                $state->save();

                return;
            }

            $this->observe(state: $state, backend: $role, successful: $result->healthy, at: $at);
            $state->save();
        }, 3);
    }

    public function setFallbackReady(
        LogicalDiskMapping $mapping,
        int $expectedEpoch,
        bool $ready,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch, $ready): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($ready && $state->isAdopting()) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($state->fallback_ready === $ready) {
                return $this->result(StateTransitionOutcome::NoChange, $state);
            }

            $state->fallback_ready = $ready;
            $state->epoch++;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function recordFallbackVerificationSucceeded(
        LogicalDiskMapping $mapping,
        int $expectedEpoch,
        CarbonImmutable $at,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch, $at): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->isAdopting() || $state->active_backend !== $mapping->preferredBackend
                || $state->recovery_phase !== RecoveryPhase::Idle) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            $state->fallback_ready = true;
            $state->epoch++;
            $state->last_verified_epoch = $state->epoch;
            $state->last_verified_at = $at;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function failOver(
        LogicalDiskMapping $mapping,
        int $expectedEpoch,
        ?string $excludingOperationUuid = null,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch, $excludingOperationUuid): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->isAdopting()) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($state->active_backend === $mapping->fallbackBackend) {
                return $this->result(StateTransitionOutcome::NoChange, $state);
            }

            if (! $state->fallback_ready || $state->fallback_suspended) {
                return $this->result(StateTransitionOutcome::FallbackNotReady, $state);
            }

            if ($this->hasUnsafeFailoverWork($mapping->logicalDisk, $excludingOperationUuid)) {
                return $this->result(StateTransitionOutcome::BacklogNotEmpty, $state);
            }

            ProviderRecovery::reset($state, BackendRole::Preferred);
            $state->active_backend = $mapping->fallbackBackend;
            $state->recovery_phase = RecoveryPhase::Idle;
            $state->recovery_started_at = null;
            $state->epoch++;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    private function hasUnsafeFailoverWork(string $logicalDisk, ?string $excludingOperationUuid): bool
    {
        $currentOperations = ObjectState::query()
            ->where('logical_disk', $logicalDisk)
            ->whereNotNull('latest_operation_uuid')
            ->select('latest_operation_uuid');

        return ReplicationOperation::query()
            ->where('logical_disk', $logicalDisk)
            ->when(
                $excludingOperationUuid !== null,
                fn ($query) => $query->where('uuid', '!=', $excludingOperationUuid),
            )
            ->whereIn('uuid', $currentOperations)
            ->whereIn('status', [
                ReplicationStatus::Preparing->value,
                ReplicationStatus::Pending->value,
                ReplicationStatus::Processing->value,
                ReplicationStatus::Failed->value,
            ])
            ->exists();
    }

    public function beginRecovery(
        LogicalDiskMapping $mapping,
        int $expectedEpoch,
        CarbonImmutable $at,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch, $at): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->active_backend !== $mapping->fallbackBackend || $state->recovery_phase !== RecoveryPhase::Idle) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($state->preferred_suspended || $state->fallback_suspended
                || ! ProviderRecovery::stable(state: $state, role: BackendRole::Preferred, at: $at)) {
                return $this->result(StateTransitionOutcome::RecoveryThresholdNotMet, $state);
            }

            $state->recovery_phase = RecoveryPhase::Recovering;
            $state->recovery_started_at = $at;
            $state->epoch++;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function beginVerification(string $logicalDisk, int $expectedEpoch): StateTransitionResult
    {
        return $this->connection()->transaction(function () use ($logicalDisk, $expectedEpoch): StateTransitionResult {
            $state = $this->lockedState($logicalDisk);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->recovery_phase !== RecoveryPhase::Recovering) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($this->hasUnfinishedWork($logicalDisk)) {
                return $this->result(StateTransitionOutcome::BacklogNotEmpty, $state);
            }

            if ($this->preferredIsUnhealthy($state, CarbonImmutable::now())) {
                return $this->result(StateTransitionOutcome::RecoveryThresholdNotMet, $state);
            }

            $state->recovery_phase = RecoveryPhase::Verifying;
            if (isset($state->adopted_namespace)) {
                $state->recovery_checkpoint = null;
            }
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function recordVerificationSucceeded(
        string $logicalDisk,
        int $expectedEpoch,
        CarbonImmutable $at,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($logicalDisk, $expectedEpoch, $at): StateTransitionResult {
            $state = $this->lockedState($logicalDisk);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->recovery_phase !== RecoveryPhase::Verifying) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($this->preferredIsUnhealthy($state, $at)) {
                return $this->result(StateTransitionOutcome::PreferredUnhealthy, $state);
            }

            if (! $this->verifiedNamespace($state)) {
                return $this->result(StateTransitionOutcome::VerificationMissing, $state);
            }
            $state->recovery_phase = RecoveryPhase::Switching;
            $state->last_verified_epoch = $expectedEpoch;
            $state->last_verified_at = $at;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function recordVerificationFailed(
        string $logicalDisk,
        int $expectedEpoch,
        bool $retryable = true,
        bool $unavailable = false,
        ?string $unavailableBackend = null,
    ): StateTransitionResult {
        return $this->connection()->transaction(function () use ($logicalDisk, $expectedEpoch, $retryable, $unavailable, $unavailableBackend): StateTransitionResult {
            $state = $this->lockedState($logicalDisk);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if (! in_array($state->recovery_phase, [RecoveryPhase::Verifying, RecoveryPhase::Switching], true)) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            $state->recovery_phase = $retryable ? RecoveryPhase::Recovering : RecoveryPhase::Blocked;
            if ($unavailable) {
                $at = CarbonImmutable::now();
                foreach (BackendRole::cases() as $role) {
                    if ($unavailableBackend === null || $state->{$role->value.'_backend'} === $unavailableBackend) {
                        ProviderRecovery::outage(state: $state, role: $role, at: $at);
                    }
                }
            }
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function cancelRecovery(LogicalDiskMapping $mapping, int $expectedEpoch): StateTransitionResult
    {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->active_backend !== $mapping->fallbackBackend || $state->recovery_phase === RecoveryPhase::Idle) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            $state->recovery_phase = RecoveryPhase::Idle;
            $state->recovery_started_at = null;
            $state->epoch++;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    public function completeFailback(LogicalDiskMapping $mapping, int $expectedEpoch): StateTransitionResult
    {
        return $this->connection()->transaction(function () use ($mapping, $expectedEpoch): StateTransitionResult {
            $state = $this->lockedState($mapping->logicalDisk);
            $this->validateMapping($state, $mapping);

            if ($state->epoch !== $expectedEpoch) {
                return $this->result(StateTransitionOutcome::StaleEpoch, $state);
            }

            if ($state->recovery_phase !== RecoveryPhase::Switching) {
                return $this->result(StateTransitionOutcome::InvalidPhase, $state);
            }

            if ($this->hasUnfinishedWork($mapping->logicalDisk)) {
                return $this->result(StateTransitionOutcome::BacklogNotEmpty, $state);
            }

            if ($state->last_verified_epoch !== $expectedEpoch || ! $this->verifiedNamespace($state)) {
                return $this->result(StateTransitionOutcome::VerificationMissing, $state);
            }

            if ($this->preferredIsUnhealthy($state, CarbonImmutable::now())) {
                return $this->result(StateTransitionOutcome::PreferredUnhealthy, $state);
            }

            $state->active_backend = $mapping->preferredBackend;
            if (isset($state->adopted_namespace)) {
                $state->recovery_checkpoint = null;
            }
            $state->recovery_phase = RecoveryPhase::Idle;
            $state->recovery_started_at = null;
            $state->epoch++;
            $state->save();

            return $this->result(StateTransitionOutcome::Applied, $state);
        }, 3);
    }

    private function recordObservation(
        string $logicalDisk,
        BackendRole $backend,
        bool $successful,
        CarbonImmutable $at,
    ): StorageState {
        return $this->connection()->transaction(function () use ($logicalDisk, $backend, $successful, $at): StorageState {
            $state = $this->lockedState($logicalDisk);
            $this->observe(state: $state, backend: $backend, successful: $successful, at: $at);
            $state->save();

            return StorageState::fromModel($state);
        }, 3);
    }

    private function observe(FailoverState $state, BackendRole $backend, bool $successful, CarbonImmutable $at): void
    {
        $prefix = $backend->value;
        $successes = "{$prefix}_consecutive_successes";
        $failures = "{$prefix}_consecutive_failures";
        $lastSuccess = "{$prefix}_last_success_at";
        $lastFailure = "{$prefix}_last_failure_at";
        $circuit = "{$prefix}_circuit_open_until";
        $latestObservation = collect([$state->{$lastSuccess}, $state->{$lastFailure}])
            ->filter()
            ->max();

        if ($latestObservation !== null && $latestObservation->isAfter($at)) {
            return;
        }

        if ($successful) {
            $state->{$successes}++;
            $state->{$failures} = 0;
            $state->{$lastSuccess} = $at;
            $state->{$circuit} = null;
        } else {
            ProviderRecovery::reset($state, $backend);
            $state->{$successes} = 0;
            $state->{$failures}++;
            $state->{$lastFailure} = $at;

            if ($state->{$failures} >= $this->failureThreshold()) {
                $state->{$circuit} = $at->addSeconds($this->circuitCooldown());
            }
        }
    }

    public function readyForVerification(string $logicalDisk, int $expectedEpoch): bool
    {
        $state = FailoverState::query()->where('logical_disk', $logicalDisk)->firstOrFail();

        return $state->epoch === $expectedEpoch && ! $this->preferredIsUnhealthy($state, CarbonImmutable::now());
    }

    private function verifiedNamespace(FailoverState $state): bool
    {
        if (! isset($state->adopted_namespace)) {
            return true;
        }
        $checkpoint = $state->recovery_checkpoint;
        $layout = new AdoptionLayout($state->logical_disk, app(RcloneConfigurationFactory::class));

        return $checkpoint !== null && $checkpoint['epoch'] === $state->epoch && $checkpoint['complete']
            && $layout->namespaceFingerprint === $state->adopted_namespace && $layout->mapping->automaticFailback;
    }

    private function preferredIsUnhealthy(FailoverState $state, CarbonImmutable $at): bool
    {
        return $state->preferred_suspended || $state->fallback_suspended || $state->preferred_probing
            || (isset($state->adopted_namespace) && ($state->fallback_probing
                || ! ProviderRecovery::stable($state, BackendRole::Fallback, $at)))
            || ! ProviderRecovery::stable(state: $state, role: BackendRole::Preferred, at: $at, failback: true)
            || $state->preferred_consecutive_failures > 0
            || $state->preferred_circuit_open_until?->isAfter($at) === true;
    }

    private function lockedState(string $logicalDisk): FailoverState
    {
        $state = FailoverState::query()
            ->where('logical_disk', $logicalDisk)
            ->lockForUpdate()
            ->first();

        if (! $state instanceof FailoverState) {
            throw new LogicalDiskNotInitializedException("Logical disk [{$logicalDisk}] is not initialized.");
        }

        return $state;
    }

    private function validateMapping(FailoverState $state, LogicalDiskMapping $mapping): void
    {
        if ($state->preferred_backend !== $mapping->preferredBackend
            || $state->fallback_backend !== $mapping->fallbackBackend
            || ! AdoptionLayout::matchesNamespace($mapping->logicalDisk, $state->adopted_namespace ?? null)
            || ! in_array($state->active_backend, [$mapping->preferredBackend, $mapping->fallbackBackend], true)) {
            throw new InvalidLogicalDiskMappingException("Configured mapping for [{$mapping->logicalDisk}] does not match its durable state.");
        }
    }

    private function hasUnfinishedWork(string $logicalDisk): bool
    {
        $currentOperations = ObjectState::query()
            ->where('logical_disk', $logicalDisk)
            ->whereNotNull('latest_operation_uuid')
            ->select('latest_operation_uuid');

        return ReplicationOperation::query()
            ->where('logical_disk', $logicalDisk)
            ->where(function ($query) use ($currentOperations): void {
                $query->whereIn('status', [
                    ReplicationStatus::Preparing->value,
                    ReplicationStatus::Pending->value,
                    ReplicationStatus::Processing->value,
                ])->orWhere(function ($query) use ($currentOperations): void {
                    $query->where('status', ReplicationStatus::Failed->value)
                        ->whereIn('uuid', $currentOperations);
                });
            })
            ->exists();
    }

    private function result(StateTransitionOutcome $outcome, FailoverState $state): StateTransitionResult
    {
        return new StateTransitionResult(
            outcome: $outcome,
            state: StorageState::fromModel($state),
        );
    }

    private function connection(): Connection
    {
        $connection = config('resilient-storage.database.connection');

        return $this->database->connection(is_string($connection) && $connection !== '' ? $connection : null);
    }

    private function failureThreshold(): int
    {
        return max(1, (int) config('resilient-storage.health.failure_threshold', 1));
    }

    private function circuitCooldown(): int
    {
        return max(1, (int) config('resilient-storage.health.circuit_cooldown', 60));
    }
}
