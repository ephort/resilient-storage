<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageRecovered;
use Ephort\ResilientStorage\Events\StorageVerificationFailed;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Support\Facades\Event;
use Mockery\MockInterface;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'filesystems.disks.documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
            'automatic_failback' => true,
        ],
        'filesystems.disks.documents-primary' => ['driver' => 'local', 'root' => '/tmp/primary'],
        'filesystems.disks.documents-fallback' => ['driver' => 'local', 'root' => '/tmp/fallback'],
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.ttl_seconds' => 90,
        'resilient-storage.timeouts.process' => 20,
        'resilient-storage.timeouts.lease' => 30,
        'resilient-storage.queue.contention_delay' => 14,
    ]);
});

function initializePhaseFourRecoveryState(): void
{
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now);
    FailoverState::query()->create([
        'logical_disk' => 'documents',
        'preferred_backend' => 'documents-primary',
        'fallback_backend' => 'documents-fallback',
        'active_backend' => 'documents-fallback',
        'recovery_phase' => RecoveryPhase::Recovering,
        'recovery_started_at' => CarbonImmutable::parse('2026-09-11 08:00:00'),
        'epoch' => 7,
        'fallback_ready' => true,
        'preferred_consecutive_successes' => 16,
        'preferred_probe_successes' => 16,
        'preferred_stable_since' => $now->subMinutes(15),
        'preferred_last_probe_at' => $now,
    ]);
}

function phaseFourRecoveryMapping(): LogicalDiskMapping
{
    return LogicalDiskMapping::fromConfig('documents');
}

function phaseFourRecoveryBacklog(): StorageMutation
{
    $at = CarbonImmutable::parse('2026-09-11 09:00:00');
    $outbox = app(ReplicationOutbox::class);
    $mapping = phaseFourRecoveryMapping();
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'recovery/backlog.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('c', 64),
        objectMetadata: [],
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied($mutation->operationUuid, $mapping, 'documents-fallback', $at);
    $outbox->markPending($mutation->operationUuid, null, $at);

    return $mutation;
}

it('leaves recovery polling to the sweep while backlog remains', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    phaseFourRecoveryBacklog();
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('verifyOneWay');
    $job = (new FinalizeStorageRecovery('documents', 7))->withFakeQueueInteractions();

    // Act
    $job->handle(app(StorageStateManager::class), app(ReplicationOutbox::class), $executor);

    // Assert
    $job->assertNotReleased();
    expect(app(StorageStateManager::class)->current('documents')->recoveryPhase)
        ->toBe(RecoveryPhase::Recovering);
});

it('verifies recovered data and completes failback to the preferred backend', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->withArgs(fn (string $source, string $target, ReplicationScope $scope): bool => $source === 'documents-fallback'
            && $target === 'documents-primary'
            && $scope->prefix === '')
        ->andReturn(ReplicationResult::success('verified'));
    Event::fake();

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle(
        app(StorageStateManager::class),
        app(ReplicationOutbox::class),
        $executor,
        app('events'),
    );
    $state = app(StorageStateManager::class)->current('documents');

    // Assert
    expect($state->activeBackend)->toBe('documents-primary')
        ->and($state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($state->recoveryStartedAt)->toBeNull()
        ->and($state->lastVerifiedEpoch)->toBe(7)
        ->and($state->lastVerifiedAt?->equalTo($now))->toBeTrue()
        ->and($state->epoch)->toBe(8);
    Event::assertDispatched(
        StorageRecovered::class,
        fn (StorageRecovered $event): bool => $event->logicalDisk === 'documents'
            && $event->backendRole === BackendRole::Preferred
            && $event->epoch === 8
            && $event->context['verified_epoch'] === 7,
    );
});

it('skips overlapping verification and lets a later worker resume after an exception', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $states = app(StorageStateManager::class);
    $outbox = app(ReplicationOutbox::class);
    $duplicate = (new FinalizeStorageRecovery('documents', 7))->withFakeQueueInteractions();
    $duplicateExecutor = Mockery::mock(ReplicationExecutor::class);
    $duplicateExecutor->shouldNotReceive('verifyOneWay');
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')->once()->andReturnUsing(
        function () use ($duplicate, $states, $outbox, $duplicateExecutor): never {
            $duplicate->handle($states, $outbox, $duplicateExecutor);

            throw new RuntimeException('Verification interrupted');
        },
    );
    $retry = Mockery::mock(ReplicationExecutor::class);
    $retry->shouldReceive('verifyOneWay')->once()->andReturn(ReplicationResult::success('verified'));

    // Act
    expect(fn () => (new FinalizeStorageRecovery('documents', 7))->handle($states, $outbox, $executor))
        ->toThrow(RuntimeException::class, 'Verification interrupted');
    $interrupted = $states->current('documents');
    (new FinalizeStorageRecovery('documents', 7))->handle($states, $outbox, $retry);

    // Assert
    $duplicate->assertNotReleased();
    expect($interrupted->recoveryPhase)->toBe(RecoveryPhase::Verifying)
        ->and($states->current('documents')->activeBackend)->toBe('documents-primary');
});

it('requires a new verification when a racing write drains before verification returns', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $outbox = app(ReplicationOutbox::class);
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')->once()->andReturnUsing(function () use ($outbox) {
        $uuid = phaseFourRecoveryBacklog()->operationUuid;
        $outbox->applyAndComplete($outbox->claim($uuid, CarbonImmutable::now()), fn () => true);

        return ReplicationResult::success('stale snapshot');
    });

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle(app(StorageStateManager::class), $outbox, $executor);

    // Assert
    $state = FailoverState::query()->sole();
    expect($state->epoch)->toBe(8)
        ->and($state->recovery_phase)->toBe(RecoveryPhase::Recovering)
        ->and($state->active_backend)->toBe('documents-fallback')
        ->and($outbox->hasUnfinishedWork('documents'))->toBeFalse();
});

it('cancels failback when preferred health regresses during verification', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturnUsing(function () use ($states, $now): ReplicationResult {
            $states->recordFailure('documents', BackendRole::Preferred, $now->addSecond());

            return ReplicationResult::success('verified');
        });

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle(
        $states,
        app(ReplicationOutbox::class),
        $executor,
    );
    $state = $states->current('documents');

    // Assert
    expect($state->activeBackend)->toBe('documents-fallback')
        ->and($state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($state->epoch)->toBe(8)
        ->and($state->lastVerifiedEpoch)->toBeNull();
});

it('ignores a stale recovery epoch without verification or state changes', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('verifyOneWay');

    // Act
    (new FinalizeStorageRecovery('documents', 6))->handle(
        app(StorageStateManager::class),
        app(ReplicationOutbox::class),
        $executor,
    );
    $state = app(StorageStateManager::class)->current('documents');

    // Assert
    expect($state->epoch)->toBe(7)
        ->and($state->activeBackend)->toBe('documents-fallback')
        ->and($state->recoveryPhase)->toBe(RecoveryPhase::Recovering);
});

it('returns to recovery for sweep redispatch after a retryable verification failure', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturn(ReplicationResult::failure('temporary compare failure', retryable: true));
    $job = (new FinalizeStorageRecovery('documents', 7))->withFakeQueueInteractions();

    // Act
    $job->handle(app(StorageStateManager::class), app(ReplicationOutbox::class), $executor);
    $state = app(StorageStateManager::class)->current('documents');

    // Assert
    $job->assertNotReleased();
    expect($state->activeBackend)->toBe('documents-fallback')
        ->and($state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($state->lastVerifiedEpoch)->toBeNull()
        ->and($state->epoch)->toBe(7);
});

it('retains recovery without release after a permanent verification failure', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturn(ReplicationResult::failure('data differs', retryable: false));
    $job = (new FinalizeStorageRecovery('documents', 7))->withFakeQueueInteractions();
    Event::fake();

    // Act
    $job->handle(
        app(StorageStateManager::class),
        app(ReplicationOutbox::class),
        $executor,
        app('events'),
    );

    // Assert
    $job->assertNotReleased();
    expect(app(StorageStateManager::class)->current('documents')->recoveryPhase)
        ->toBe(RecoveryPhase::Blocked);
    Event::assertDispatched(
        StorageVerificationFailed::class,
        fn (StorageVerificationFailed $event): bool => $event->logicalDisk === 'documents'
            && $event->epoch === 7
            && $event->context['reason'] === 'data differs'
            && $event->context['retryable'] === false,
    );
});

it('cancels queued recovery when automatic failback is disabled', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    config()->set('filesystems.disks.documents.automatic_failback', false);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('verifyOneWay');

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle(
        app(StorageStateManager::class),
        app(ReplicationOutbox::class),
        $executor,
    );
    $state = app(StorageStateManager::class)->current('documents');

    // Assert
    expect($state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($state->activeBackend)->toBe('documents-fallback')
        ->and($state->epoch)->toBe(8);
});

it('emits a durable-observability event when recovery finalization exhausts its queue attempts', function (): void {
    // Arrange
    Event::fake();

    // Act
    (new FinalizeStorageRecovery('documents', 7))->failed(new RuntimeException('worker exhausted'));

    // Assert
    Event::assertDispatched(
        StorageMaintenanceFailed::class,
        fn (StorageMaintenanceFailed $event): bool => $event->job === FinalizeStorageRecovery::class
            && $event->logicalDisk === 'documents'
            && $event->expectedEpoch === 7
            && $event->reason === RuntimeException::class,
    );
});

it('rejects a stale window both before verification and under the final cutover lock', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $states = app(StorageStateManager::class);
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('verifyOneWay');
    setStorageTestNow(CarbonImmutable::now()->addSeconds(121));

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle($states, app(ReplicationOutbox::class), $executor);
    $state = FailoverState::query()->firstOrFail();
    $state->update(['recovery_phase' => RecoveryPhase::Switching, 'last_verified_epoch' => 7, 'last_verified_at' => CarbonImmutable::now()]);
    $result = $states->completeFailback(phaseFourRecoveryMapping(), 7);

    // Assert
    expect($result->state->activeBackend)->toBe('documents-fallback')
        ->and($result->state->epoch)->toBe(7);
});

it('fences a verification that discovers an outage without changing authority or routing counters', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourRecoveryState();
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')->once()->andReturn(ReplicationResult::failure(
        message: 'Network unavailable',
        retryable: true,
        cause: ProviderFailure::Unavailable,
        affectedBackend: 'documents-fallback',
    ));
    Event::fake([StorageVerificationFailed::class]);

    // Act
    (new FinalizeStorageRecovery('documents', 7))->handle(app(StorageStateManager::class), app(ReplicationOutbox::class), $executor, app('events'));
    $state = FailoverState::query()->firstOrFail();

    // Assert
    Event::assertDispatched(StorageVerificationFailed::class, fn ($event) => $event->backendRole === BackendRole::Fallback);
    expect($state->active_backend)->toBe('documents-fallback')
        ->and($state->epoch)->toBe(8)
        ->and($state->fallback_suspended)->toBeTrue()
        ->and($state->preferred_suspended)->toBeFalse()
        ->and($state->fallback_consecutive_failures)->toBe(0);
});
