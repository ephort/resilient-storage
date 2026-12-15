<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Exceptions\LogicalDiskNotInitializedException;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();

    config()->set([
        'resilient-storage.health.failure_threshold' => 2,
        'resilient-storage.health.recovery_threshold' => 3,
        'resilient-storage.health.minimum_stable_seconds' => 120,
        'resilient-storage.health.failback_stable_seconds' => 120,
        'resilient-storage.health.circuit_cooldown' => 60,
    ]);
});

function storageStateMapping(
    string $logicalDisk = 'documents',
    string $preferredBackend = 'documents-primary',
    string $fallbackBackend = 'documents-fallback',
): LogicalDiskMapping {
    return LogicalDiskMapping::fromArray(logicalDisk: $logicalDisk, configuration: [
        'driver' => 'resilient',
        'preferred' => $preferredBackend,
        'fallback' => $fallbackBackend,
    ]);
}

function storageStateManager(): StorageStateManager
{
    return app(StorageStateManager::class);
}

function createStorageStateBacklog(
    string $logicalDisk,
    int $stateEpoch,
    ReplicationStatus $status = ReplicationStatus::Pending,
): string {
    $suffix = (string) Str::uuid();
    $path = "backlog/{$suffix}.txt";
    $objectId = DB::table(config('resilient-storage.database.tables.object_states'))->insertGetId([
        'logical_disk' => $logicalDisk,
        'path' => $path,
        'path_hash' => hash('sha256', $path),
        'generation' => 1,
        'desired_state' => 'present',
    ]);

    $uuid = (string) Str::uuid();
    DB::table(config('resilient-storage.database.tables.replication_operations'))->insert([
        'uuid' => $uuid,
        'storage_object_state_id' => $objectId,
        'logical_disk' => $logicalDisk,
        'path' => $path,
        'path_hash' => hash('sha256', $path),
        'generation' => 1,
        'state_epoch' => $stateEpoch,
        'operation_type' => 'copy',
        'target_backend' => "{$logicalDisk}-primary",
        'status' => $status->value,
    ]);
    DB::table(config('resilient-storage.database.tables.object_states'))
        ->where('id', $objectId)
        ->update(['latest_operation_uuid' => $uuid]);

    return $uuid;
}

function failOverStorageState(StorageStateManager $manager, LogicalDiskMapping $mapping): int
{
    $ready = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);
    $failedOver = $manager->failOver($mapping, $ready->state->epoch);

    return $failedOver->state->epoch;
}

function beginStorageRecovery(
    StorageStateManager $manager,
    LogicalDiskMapping $mapping,
    CarbonImmutable $at,
): int {
    $epoch = failOverStorageState($manager, $mapping);

    for ($offset = 0; $offset <= 3; $offset++) {
        successfulPreferredProbe($manager, $mapping, $at->addMinutes($offset));
    }

    return $manager->beginRecovery(mapping: $mapping, expectedEpoch: $epoch, at: $at->addMinutes(3))->state->epoch;
}

function successfulPreferredProbe(StorageStateManager $manager, LogicalDiskMapping $mapping, CarbonImmutable $at): void
{
    setStorageTestNow($at);
    $manager->reserveProbe(mapping: $mapping, role: BackendRole::Preferred, at: $at);
    $manager->finishProbe(mapping: $mapping, role: BackendRole::Preferred, started: $at, result: HealthProbeResult::healthy());
}

it('initializes durable state once and returns the persisted state on repeated initialization', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();

    // Act
    $initialized = $manager->initialize($mapping);
    $manager->recordSuccess(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $reinitialized = $manager->initialize($mapping);

    // Assert
    expect($initialized->logicalDisk)->toBe('documents')
        ->and($initialized->preferredBackend)->toBe('documents-primary')
        ->and($initialized->fallbackBackend)->toBe('documents-fallback')
        ->and($initialized->activeBackend)->toBe('documents-primary')
        ->and($initialized->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($initialized->epoch)->toBe(1)
        ->and($initialized->fallbackReady)->toBeFalse()
        ->and($reinitialized->preferredConsecutiveSuccesses)->toBe(1)
        ->and(FailoverState::query()->count())->toBe(1);
});

it('requires a logical disk to be initialized before it can be read or observed', function (): void {
    // Arrange
    $manager = storageStateManager();
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');

    // Act and Assert
    expect(fn () => $manager->current('missing'))->toThrow(LogicalDiskNotInitializedException::class)
        ->and(fn () => $manager->recordFailure(logicalDisk: 'missing', backend: BackendRole::Preferred, at: $at))
        ->toThrow(LogicalDiskNotInitializedException::class);
});

it('rejects configured mappings that disagree with durable state', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $changedPreferred = storageStateMapping(preferredBackend: 'replacement-primary');
    $changedFallback = storageStateMapping(fallbackBackend: 'replacement-fallback');
    $ready = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);

    // Act and Assert
    expect(fn () => $manager->initialize($changedPreferred))->toThrow(InvalidLogicalDiskMappingException::class)
        ->and(fn () => $manager->initialize($changedFallback))
        ->toThrow(InvalidLogicalDiskMappingException::class)
        ->and(fn () => $manager->setFallbackReady(
            mapping: $changedFallback,
            expectedEpoch: $ready->state->epoch,
            ready: false,
        ))
        ->toThrow(InvalidLogicalDiskMappingException::class)
        ->and($manager->current('documents')->activeBackend)->toBe('documents-primary')
        ->and($manager->current('documents')->fallbackReady)->toBeTrue()
        ->and($manager->current('documents')->epoch)->toBe($ready->state->epoch);
});

it('maintains independent state, health, and epochs for each logical disk', function (): void {
    // Arrange
    $manager = storageStateManager();
    $documents = storageStateMapping();
    $avatars = storageStateMapping(
        logicalDisk: 'avatars',
        preferredBackend: 'avatars-primary',
        fallbackBackend: 'avatars-fallback',
    );
    $manager->initialize($documents);
    $manager->initialize($avatars);
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');

    // Act
    $manager->recordFailure(logicalDisk: 'documents', backend: BackendRole::Preferred, at: $at);
    $manager->setFallbackReady(mapping: $documents, expectedEpoch: 1, ready: true);
    $documentState = $manager->current('documents');
    $avatarState = $manager->current('avatars');

    // Assert
    expect($documentState->epoch)->toBe(2)
        ->and($documentState->fallbackReady)->toBeTrue()
        ->and($documentState->preferredConsecutiveFailures)->toBe(1)
        ->and($avatarState->epoch)->toBe(1)
        ->and($avatarState->fallbackReady)->toBeFalse()
        ->and($avatarState->preferredConsecutiveFailures)->toBe(0);
});

it('requires fallback readiness and applies epoch CAS before idempotency', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);

    // Act
    $notReady = $manager->failOver($mapping, 1);
    $ready = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);
    $staleReady = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);
    $unchangedReady = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 2, ready: true);
    $failedOver = $manager->failOver($mapping, 2);
    $staleFailover = $manager->failOver($mapping, 2);
    $unchangedFailover = $manager->failOver($mapping, 3);

    // Assert
    expect($notReady->outcome)->toBe(StateTransitionOutcome::FallbackNotReady)
        ->and($notReady->state->epoch)->toBe(1)
        ->and($ready->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($ready->state->epoch)->toBe(2)
        ->and($staleReady->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($unchangedReady->outcome)->toBe(StateTransitionOutcome::NoChange)
        ->and($failedOver->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($failedOver->state->activeBackend)->toBe('documents-fallback')
        ->and($failedOver->state->epoch)->toBe(3)
        ->and($staleFailover->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($unchangedFailover->outcome)->toBe(StateTransitionOutcome::NoChange);
});

it('tracks backend health independently and opens and closes circuits at the configured threshold', function (): void {
    // Arrange
    config()->set('resilient-storage.health.circuit_cooldown', 30);
    $manager = storageStateManager();
    $manager->initialize(storageStateMapping());
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');

    // Act
    $firstFailure = $manager->recordFailure(logicalDisk: 'documents', backend: BackendRole::Preferred, at: $at);
    $secondFailure = $manager->recordFailure(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $at->addSecond(),
    );
    $fallbackFailure = $manager->recordFailure(
        logicalDisk: 'documents',
        backend: BackendRole::Fallback,
        at: $at->addSeconds(2),
    );
    $openBeforeExpiry = $manager->isCircuitOpen(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $at->addSeconds(30),
    );
    $openAtExpiry = $manager->isCircuitOpen(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $at->addSeconds(31),
    );
    $success = $manager->recordSuccess(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $at->addSeconds(32),
    );

    // Assert
    expect($firstFailure->preferredConsecutiveFailures)->toBe(1)
        ->and($firstFailure->preferredCircuitOpenUntil)->toBeNull()
        ->and($secondFailure->preferredConsecutiveFailures)->toBe(2)
        ->and($secondFailure->preferredCircuitOpenUntil?->equalTo($at->addSeconds(31)))->toBeTrue()
        ->and($fallbackFailure->fallbackConsecutiveFailures)->toBe(1)
        ->and($fallbackFailure->preferredConsecutiveFailures)->toBe(2)
        ->and($openBeforeExpiry)->toBeTrue()
        ->and($openAtExpiry)->toBeFalse()
        ->and($success->preferredConsecutiveSuccesses)->toBe(1)
        ->and($success->preferredConsecutiveFailures)->toBe(0)
        ->and($success->preferredCircuitOpenUntil)->toBeNull();
});

it('ignores stale health observations without changing counters, timestamps, or circuits', function (): void {
    // Arrange
    $manager = storageStateManager();
    $manager->initialize(storageStateMapping());
    $latest = CarbonImmutable::parse('2026-09-10 10:00:10');
    $manager->recordFailure(logicalDisk: 'documents', backend: BackendRole::Preferred, at: $latest);
    $manager->recordFailure(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $latest->addSecond(),
    );

    // Act
    $state = $manager->recordSuccess(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: $latest->subSecond(),
    );

    // Assert
    expect($state->preferredConsecutiveSuccesses)->toBe(0)
        ->and($state->preferredConsecutiveFailures)->toBe(2)
        ->and($state->preferredCircuitOpenUntil?->equalTo($latest->addSeconds(61)))->toBeTrue();
});

it('orders health observations within the same second', function (): void {
    // Arrange
    $manager = storageStateManager();
    $manager->initialize(storageStateMapping());
    $newer = CarbonImmutable::parse('2026-09-10 10:00:10.800000');
    $manager->recordFailure(logicalDisk: 'documents', backend: BackendRole::Preferred, at: $newer);

    // Act
    $state = $manager->recordSuccess(
        logicalDisk: 'documents',
        backend: BackendRole::Preferred,
        at: CarbonImmutable::parse('2026-09-10 10:00:10.100000'),
    );

    // Assert
    expect($state->preferredConsecutiveSuccesses)->toBe(0)
        ->and($state->preferredConsecutiveFailures)->toBe(1)
        ->and($state->preferredLastFailureAt?->format('u'))->toBe('800000');
});

it('requires the preferred recovery threshold before recovery can begin', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = failOverStorageState($manager, $mapping);
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');
    successfulPreferredProbe($manager, $mapping, $at->subMinute());
    successfulPreferredProbe($manager, $mapping, $at);
    $manager->recordSuccess(logicalDisk: 'documents', backend: BackendRole::Preferred, at: $at->addSecond());

    // Act
    $belowThreshold = $manager->beginRecovery(mapping: $mapping, expectedEpoch: $epoch, at: $at->addMinute());
    successfulPreferredProbe($manager, $mapping, $at->addMinute());
    $started = $manager->beginRecovery(mapping: $mapping, expectedEpoch: $epoch, at: $at->addMinute());
    $staleRetry = $manager->beginRecovery(mapping: $mapping, expectedEpoch: $epoch, at: $at->addMinutes(2));
    $currentRetry = $manager->beginRecovery(
        mapping: $mapping,
        expectedEpoch: $started->state->epoch,
        at: $at->addMinutes(2),
    );

    // Assert
    expect($belowThreshold->outcome)->toBe(StateTransitionOutcome::RecoveryThresholdNotMet)
        ->and($belowThreshold->state->epoch)->toBe($epoch)
        ->and($started->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($started->state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($started->state->recoveryStartedAt?->equalTo($at->addMinute()))->toBeTrue()
        ->and($started->state->epoch)->toBe($epoch + 1)
        ->and($staleRetry->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($currentRetry->outcome)->toBe(StateTransitionOutcome::InvalidPhase);
});

it('only starts recovery while fallback is active and the phase is idle', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');
    for ($offset = 0; $offset < 3; $offset++) {
        $manager->recordSuccess(
            logicalDisk: 'documents',
            backend: BackendRole::Preferred,
            at: $at->addSeconds($offset),
        );
    }

    // Act
    $result = $manager->beginRecovery(mapping: $mapping, expectedEpoch: 1, at: $at->addMinute());

    // Assert
    expect($result->outcome)->toBe(StateTransitionOutcome::InvalidPhase)
        ->and($result->state->activeBackend)->toBe('documents-primary')
        ->and($result->state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($result->state->epoch)->toBe(1);
});

it('cancels an active recovery and clears its start time with an epoch increment', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );

    // Act
    $stale = $manager->cancelRecovery($mapping, $epoch - 1);
    $cancelled = $manager->cancelRecovery($mapping, $epoch);
    $repeated = $manager->cancelRecovery($mapping, $cancelled->state->epoch);

    // Assert
    expect($stale->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($cancelled->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($cancelled->state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($cancelled->state->recoveryStartedAt)->toBeNull()
        ->and($cancelled->state->epoch)->toBe($epoch + 1)
        ->and($repeated->outcome)->toBe(StateTransitionOutcome::InvalidPhase);
});

it('blocks verification while unfinished work exists even when it belongs to an old epoch', function (ReplicationStatus $status): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $operationUuid = createStorageStateBacklog(logicalDisk: 'documents', stateEpoch: 1, status: $status);

    // Act
    $blocked = $manager->beginVerification('documents', $epoch);
    DB::table(config('resilient-storage.database.tables.replication_operations'))
        ->where('uuid', $operationUuid)
        ->update(['status' => ReplicationStatus::Completed->value]);
    $started = $manager->beginVerification('documents', $epoch);

    // Assert
    expect($blocked->outcome)->toBe(StateTransitionOutcome::BacklogNotEmpty)
        ->and($blocked->state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($started->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($started->state->recoveryPhase)->toBe(RecoveryPhase::Verifying)
        ->and($started->state->epoch)->toBe($epoch);
})->with([
    'preparing' => ReplicationStatus::Preparing,
    'pending' => ReplicationStatus::Pending,
    'processing' => ReplicationStatus::Processing,
]);

it('enforces epoch and recovery phase requirements when verification begins', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );

    // Act
    $stale = $manager->beginVerification('documents', $epoch - 1);
    $started = $manager->beginVerification('documents', $epoch);
    $repeated = $manager->beginVerification('documents', $epoch);

    // Assert
    expect($stale->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($started->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($started->state->recoveryPhase)->toBe(RecoveryPhase::Verifying)
        ->and($repeated->outcome)->toBe(StateTransitionOutcome::InvalidPhase);
});

it('records successful verification for the current epoch before switching', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $manager->beginVerification('documents', $epoch);
    $verifiedAt = CarbonImmutable::parse('2026-09-10 10:05:00');

    // Act
    $stale = $manager->recordVerificationSucceeded(
        logicalDisk: 'documents',
        expectedEpoch: $epoch - 1,
        at: $verifiedAt,
    );
    $verified = $manager->recordVerificationSucceeded(
        logicalDisk: 'documents',
        expectedEpoch: $epoch,
        at: $verifiedAt,
    );
    $repeated = $manager->recordVerificationSucceeded(
        logicalDisk: 'documents',
        expectedEpoch: $epoch,
        at: $verifiedAt,
    );

    // Assert
    expect($stale->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($verified->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($verified->state->recoveryPhase)->toBe(RecoveryPhase::Switching)
        ->and($verified->state->lastVerifiedEpoch)->toBe($epoch)
        ->and($verified->state->lastVerifiedAt?->equalTo($verifiedAt))->toBeTrue()
        ->and($verified->state->epoch)->toBe($epoch)
        ->and($repeated->outcome)->toBe(StateTransitionOutcome::InvalidPhase);
});

it('returns to recovery when verification fails from verifying or switching', function (bool $verificationSucceeded): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $manager->beginVerification('documents', $epoch);
    if ($verificationSucceeded) {
        $manager->recordVerificationSucceeded(
            logicalDisk: 'documents',
            expectedEpoch: $epoch,
            at: CarbonImmutable::parse('2026-09-10 10:05:00'),
        );
    }

    // Act
    $failed = $manager->recordVerificationFailed('documents', $epoch);
    $repeated = $manager->recordVerificationFailed('documents', $epoch);

    // Assert
    expect($failed->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($failed->state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($failed->state->epoch)->toBe($epoch)
        ->and($repeated->outcome)->toBe(StateTransitionOutcome::InvalidPhase);
})->with([
    'verifying phase' => false,
    'switching phase' => true,
]);

it('requires switching phase, an empty backlog, and current-epoch verification to fail back', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $wrongPhase = $manager->completeFailback($mapping, $epoch);
    FailoverState::query()->where('logical_disk', 'documents')->update([
        'recovery_phase' => RecoveryPhase::Switching->value,
    ]);

    // Act
    $unverified = $manager->completeFailback($mapping, $epoch);
    FailoverState::query()->where('logical_disk', 'documents')->update([
        'last_verified_epoch' => $epoch,
        'last_verified_at' => CarbonImmutable::parse('2026-09-10 10:05:00'),
    ]);
    $operationUuid = createStorageStateBacklog('documents', $epoch);
    $blocked = $manager->completeFailback($mapping, $epoch);
    DB::table(config('resilient-storage.database.tables.replication_operations'))
        ->where('uuid', $operationUuid)
        ->update(['status' => ReplicationStatus::Completed->value]);
    $completed = $manager->completeFailback($mapping, $epoch);
    $staleRetry = $manager->completeFailback($mapping, $epoch);

    // Assert
    expect($wrongPhase->outcome)->toBe(StateTransitionOutcome::InvalidPhase)
        ->and($unverified->outcome)->toBe(StateTransitionOutcome::VerificationMissing)
        ->and($blocked->outcome)->toBe(StateTransitionOutcome::BacklogNotEmpty)
        ->and($completed->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($completed->state->activeBackend)->toBe('documents-primary')
        ->and($completed->state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($completed->state->recoveryStartedAt)->toBeNull()
        ->and($completed->state->epoch)->toBe($epoch + 1)
        ->and($staleRetry->outcome)->toBe(StateTransitionOutcome::StaleEpoch);
});

it('completes the verified recovery and failback workflow end to end', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    $verifiedAt = CarbonImmutable::parse('2026-09-10 10:05:00');

    // Act
    $verification = $manager->beginVerification('documents', $epoch);
    $verified = $manager->recordVerificationSucceeded(
        logicalDisk: 'documents',
        expectedEpoch: $epoch,
        at: $verifiedAt,
    );
    $failedBack = $manager->completeFailback($mapping, $epoch);

    // Assert
    expect($verification->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($verified->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($failedBack->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($failedBack->state->activeBackend)->toBe('documents-primary')
        ->and($failedBack->state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($failedBack->state->lastVerifiedEpoch)->toBe($epoch)
        ->and($failedBack->state->lastVerifiedAt?->equalTo($verifiedAt))->toBeTrue()
        ->and($failedBack->state->epoch)->toBe($epoch + 1);
});

it('blocks failback when the current generation has permanently failed replication', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $epoch = beginStorageRecovery(
        manager: $manager,
        mapping: $mapping,
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
    );
    FailoverState::query()->where('logical_disk', 'documents')->update([
        'recovery_phase' => RecoveryPhase::Switching->value,
        'last_verified_epoch' => $epoch,
        'last_verified_at' => CarbonImmutable::parse('2026-09-10 10:05:00'),
    ]);
    createStorageStateBacklog('documents', $epoch, ReplicationStatus::Failed);

    // Act
    $result = $manager->completeFailback($mapping, $epoch);

    // Assert
    expect($result->outcome)->toBe(StateTransitionOutcome::BacklogNotEmpty)
        ->and($result->state->activeBackend)->toBe('documents-fallback')
        ->and($result->state->recoveryPhase)->toBe(RecoveryPhase::Switching);
});

it('advances one step per complete batch and subsequent probe, then clears the limit on drain', function (): void {
    // Arrange
    $manager = storageStateManager();
    $mapping = storageStateMapping();
    $manager->initialize($mapping);
    $start = CarbonImmutable::parse('2026-09-10 10:00:00');
    $backend = $mapping->preferredBackend;
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: $backend, at: $start->subMinute());
    $operations = [];
    for ($i = 0; $i < 8; $i++) {
        $operations[] = createStorageStateBacklog('documents', 1);
    }
    $state = FailoverState::query()->firstOrFail();
    $complete = function () use (&$operations, $state, $backend): void {
        DB::table(config('resilient-storage.database.tables.replication_operations'))
            ->where('uuid', array_pop($operations))
            ->update(['status' => ReplicationStatus::Completed->value]);
        ProviderRecovery::completed($state->refresh(), $backend);
    };

    // Act
    $limits = [];
    foreach ([0, 0, 0, 1, 1, 1, 4] as $minute => $completed) {
        for ($i = 0; $i < $completed; $i++) {
            $complete();
        }
        successfulPreferredProbe($manager, $mapping, $start->addMinutes($minute));
        $limits[] = ProviderRecovery::limit($state->refresh(), $backend);
    }
    $complete();
    $drained = ProviderRecovery::limit($state->refresh(), $backend);
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: $backend, at: $start->addMinutes(7));

    // Assert
    expect($limits)->toBe([1, 1, 1, 2, 2, 4, 8])
        ->and($drained)->toBe(PHP_INT_MAX)
        ->and(ProviderRecovery::limit($state->refresh(), $backend))->toBe(1)
        ->and($state->preferred_suspended)->toBeTrue();
});
