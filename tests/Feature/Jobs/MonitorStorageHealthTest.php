<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageRecoveryStarted;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Event;
use Mockery\MockInterface;

beforeEach(function (): void {
    config()->set([
        'filesystems.disks.documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
            'automatic_failback' => true,
        ],
        'filesystems.disks.documents-primary' => ['driver' => 'local', 'root' => '/tmp/primary'],
        'filesystems.disks.documents-fallback' => ['driver' => 'local', 'root' => '/tmp/fallback'],
        'resilient-storage.health.failure_threshold' => 1,
        'resilient-storage.health.recovery_threshold' => 1,
        'resilient-storage.health.minimum_stable_seconds' => 60,
        'resilient-storage.health.failback_stable_seconds' => 60,
        'resilient-storage.health.circuit_cooldown' => 60,
    ]);
});

function phaseFourMonitorMapping(): LogicalDiskMapping
{
    return LogicalDiskMapping::fromConfig('documents');
}

function initializePhaseFourMonitorState(): void
{
    app(StorageStateManager::class)->initialize(phaseFourMonitorMapping());
}

function seedMonitorWindow(CarbonImmutable $last): void
{
    FailoverState::query()->firstOrFail()->update([
        'preferred_stable_since' => $last->subMinute(),
        'preferred_last_probe_at' => $last,
        'preferred_probe_successes' => 2,
    ]);
}

it('uses the dedicated health queue and two-backend timeout budget', function (): void {
    // Arrange
    config()->set('resilient-storage.queue.connection', 'redis-storage');
    config()->set('resilient-storage.queue.health_connection', 'redis-storage-health');
    config()->set('resilient-storage.queue.health_name', 'storage-health');
    config()->set('resilient-storage.timeouts.health_job', 1020);

    // Act
    $job = new MonitorStorageHealth('documents');

    // Assert
    expect($job->connection)->toBe('redis-storage-health')
        ->and($job->queue)->toBe('storage-health')
        ->and($job->timeout)->toBe(1020);
});

it('uses the replication connection when no dedicated health connection is configured', function (): void {
    // Arrange
    config()->set('resilient-storage.queue.connection', 'redis-storage');
    config()->set('resilient-storage.queue.health_connection', '');

    // Act
    $job = new MonitorStorageHealth('documents');

    // Assert
    expect($job->connection)->toBe('redis-storage')
        ->and($job->queue)->toBe('storage-health');
});

it('records independent preferred and fallback health observations', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 11:00:00');
    setStorageTestNow($now);
    Bus::fake();
    /** @var MockInterface&StorageHealthProbe $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')
        ->once()
        ->with('documents-primary')
        ->andReturn(HealthProbeResult::unhealthy('primary unavailable'));
    $probe->shouldReceive('probe')
        ->once()
        ->with('documents-fallback')
        ->andReturn(HealthProbeResult::healthy());

    // Act
    (new MonitorStorageHealth('documents'))->handle(
        $probe,
        app(StorageStateManager::class),
        app(StorageJobDispatcher::class),
    );
    $state = FailoverState::query()->where('logical_disk', 'documents')->firstOrFail();

    // Assert
    expect($state->preferred_consecutive_failures)->toBe(1)
        ->and($state->preferred_last_failure_at?->equalTo($now))->toBeTrue()
        ->and($state->preferred_circuit_open_until?->equalTo($now->addMinute()))->toBeTrue()
        ->and($state->fallback_consecutive_successes)->toBe(1)
        ->and($state->fallback_last_success_at?->equalTo($now))->toBeTrue();
    Bus::assertNotDispatched(FinalizeStorageRecovery::class);
});

it('begins eligible recovery and dispatches finalization for the new epoch', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 11:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $ready = $states->setFallbackReady(phaseFourMonitorMapping(), expectedEpoch: 1, ready: true);
    $failedOver = $states->failOver(phaseFourMonitorMapping(), $ready->state->epoch);
    seedMonitorWindow($now->subMinute());
    Bus::fake();
    Event::fake();
    /** @var MockInterface&StorageHealthProbe $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->with('documents-primary')->once()->andReturn(HealthProbeResult::healthy());
    $probe->shouldReceive('probe')->with('documents-fallback')->once()->andReturn(HealthProbeResult::healthy());

    // Act
    (new MonitorStorageHealth('documents'))->handle(
        $probe,
        $states,
        app(StorageJobDispatcher::class),
        app('events'),
    );
    $state = $states->current('documents');

    // Assert
    expect($state->activeBackend)->toBe('documents-fallback')
        ->and($state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($state->epoch)->toBe($failedOver->state->epoch + 1)
        ->and($state->recoveryStartedAt?->equalTo($now))->toBeTrue();
    Bus::assertDispatched(
        FinalizeStorageRecovery::class,
        fn (FinalizeStorageRecovery $job): bool => $job->logicalDisk === 'documents'
            && $job->expectedEpoch === $state->epoch,
    );
    Event::assertDispatched(
        StorageRecoveryStarted::class,
        fn (StorageRecoveryStarted $event): bool => $event->logicalDisk === 'documents'
            && $event->backendRole === BackendRole::Preferred
            && $event->epoch === $state->epoch
            && $event->operationUuid === null,
    );
});

it('dispatches finalization when recovery is already in progress', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 11:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $ready = $states->setFallbackReady(phaseFourMonitorMapping(), expectedEpoch: 1, ready: true);
    $failedOver = $states->failOver(phaseFourMonitorMapping(), $ready->state->epoch);
    seedMonitorWindow($now->subSecond());
    $recovering = $states->beginRecovery(phaseFourMonitorMapping(), $failedOver->state->epoch, $now->subSecond());
    Bus::fake();
    /** @var MockInterface&StorageHealthProbe $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->twice()->andReturn(HealthProbeResult::healthy());

    // Act
    (new MonitorStorageHealth('documents'))->handle($probe, $states, app(StorageJobDispatcher::class));

    // Assert
    Bus::assertDispatched(
        FinalizeStorageRecovery::class,
        fn (FinalizeStorageRecovery $job): bool => $job->expectedEpoch === $recovering->state->epoch,
    );
});

it('cancels recovery when preferred health regresses', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 11:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $ready = $states->setFallbackReady(phaseFourMonitorMapping(), expectedEpoch: 1, ready: true);
    $failedOver = $states->failOver(phaseFourMonitorMapping(), $ready->state->epoch);
    seedMonitorWindow($now->subSecond());
    $recovering = $states->beginRecovery(phaseFourMonitorMapping(), $failedOver->state->epoch, $now->subSecond());
    Bus::fake();
    /** @var MockInterface&StorageHealthProbe $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->with('documents-primary')->once()->andReturn(HealthProbeResult::unhealthy('down'));
    $probe->shouldReceive('probe')->with('documents-fallback')->once()->andReturn(HealthProbeResult::healthy());

    // Act
    (new MonitorStorageHealth('documents'))->handle($probe, $states, app(StorageJobDispatcher::class));
    $state = $states->current('documents');

    // Assert
    expect($state->recoveryPhase)->toBe(RecoveryPhase::Idle)
        ->and($state->activeBackend)->toBe('documents-fallback')
        ->and($state->epoch)->toBe($recovering->state->epoch + 1);
    Bus::assertNotDispatched(FinalizeStorageRecovery::class);
});

it('does not cancel recovery for a stale failed probe superseded by a newer success', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 11:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $ready = $states->setFallbackReady(phaseFourMonitorMapping(), expectedEpoch: 1, ready: true);
    $failedOver = $states->failOver(phaseFourMonitorMapping(), $ready->state->epoch);
    seedMonitorWindow($now->subSecond());
    $recovering = $states->beginRecovery(phaseFourMonitorMapping(), $failedOver->state->epoch, $now->subSecond());
    Bus::fake();
    /** @var MockInterface&StorageHealthProbe $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')
        ->with('documents-primary')
        ->once()
        ->andReturnUsing(function () use ($states, $now): HealthProbeResult {
            $states->recordSuccess('documents', BackendRole::Preferred, $now->addSecond());

            return HealthProbeResult::unhealthy('stale failure');
        });
    $probe->shouldReceive('probe')->with('documents-fallback')->once()->andReturn(HealthProbeResult::healthy());

    // Act
    (new MonitorStorageHealth('documents'))->handle($probe, $states, app(StorageJobDispatcher::class));
    $state = $states->current('documents');

    // Assert
    expect($state->recoveryPhase)->toBe(RecoveryPhase::Recovering)
        ->and($state->epoch)->toBe($recovering->state->epoch);
    Bus::assertDispatched(FinalizeStorageRecovery::class);
});

it('emits a durable-observability event when the monitor job exhausts its queue attempts', function (): void {
    // Arrange
    Event::fake();

    // Act
    (new MonitorStorageHealth('documents'))->failed(new RuntimeException('worker exhausted'));

    // Assert
    Event::assertDispatched(
        StorageMaintenanceFailed::class,
        fn (StorageMaintenanceFailed $event): bool => $event->job === MonitorStorageHealth::class
            && $event->logicalDisk === 'documents'
            && $event->expectedEpoch === null
            && $event->reason === RuntimeException::class,
    );
});

it('resumes each dependency independently without changing authority or requiring automatic routing', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    config()->set([
        'filesystems.disks.documents.automatic_failback' => false,
        'resilient-storage.health.recovery_threshold' => 5,
        'resilient-storage.health.minimum_stable_seconds' => 300,
    ]);
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 10:00:00');
    $states = app(StorageStateManager::class);
    Bus::fake();
    $jobs = app(StorageJobDispatcher::class);
    foreach (['documents-primary', 'documents-fallback'] as $backend) {
        ProviderRecovery::suspend(logicalDisk: 'documents', backend: $backend, at: $now->subMinute());
    }
    $initial = FailoverState::query()->firstOrFail();
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->with('documents-primary')->times(6)->andReturn(HealthProbeResult::healthy());
    $probe->shouldReceive('probe')->with('documents-fallback')->times(6)
        ->andReturn(HealthProbeResult::unhealthy('unavailable', cause: ProviderFailure::Unavailable));

    // Act
    for ($minute = 0; $minute <= 4; $minute++) {
        setStorageTestNow($now->addMinutes($minute));
        $job = new MonitorStorageHealth('documents');
        $job->handle($probe, $states, $jobs);
        (new MonitorStorageHealth('documents'))->handle($probe, $states, $jobs);
    }
    $before = $initial->fresh();
    setStorageTestNow($now->addMinutes(5));
    $job->handle($probe, $states, $jobs);
    $replayed = $initial->fresh();
    (new MonitorStorageHealth('documents'))->handle($probe, $states, $jobs);
    $after = $initial->fresh();

    // Assert
    expect($initial->preferred_consecutive_failures)->toBe(0)
        ->and($initial->fallback_consecutive_failures)->toBe(0)
        ->and($before->preferred_probe_successes)->toBe(5)
        ->and($before->preferred_suspended)->toBeTrue()
        ->and($replayed->preferred_suspended)->toBeTrue()
        ->and($after->preferred_suspended)->toBeFalse()
        ->and($after->fallback_suspended)->toBeTrue()
        ->and($after->active_backend)->toBe('documents-primary')
        ->and($after->epoch)->toBe(1);
    Bus::assertNotDispatched(FinalizeStorageRecovery::class);
});

it('rejects overlapping and pre-outage probes and starts fresh after a gap or unsuccessful capability check', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 10:00:00.123456');
    $mapping = phaseFourMonitorMapping();
    $states = app(StorageStateManager::class);
    $role = BackendRole::Fallback;
    $states->reserveProbe(mapping: $mapping, role: $role, at: $now);
    $overlap = $states->reserveProbe(mapping: $mapping, role: $role, at: $now->addMinute());
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: 'documents-fallback', at: $now->addSecond());

    // Act
    setStorageTestNow($now->addSeconds(2));
    $states->finishProbe(mapping: $mapping, role: $role, started: $now, result: HealthProbeResult::healthy());
    $states->recordSuccess(logicalDisk: 'documents', backend: $role, at: $now->addSeconds(3));
    $initial = FailoverState::query()->firstOrFail();
    foreach ([1, 4, 5, 6] as $minute) {
        $at = $now->addMinutes($minute);
        setStorageTestNow($at);
        $states->reserveProbe(mapping: $mapping, role: $role, at: $at);
        $result = $minute === 5 ? HealthProbeResult::unhealthy('unknown') : HealthProbeResult::healthy();
        $states->finishProbe(mapping: $mapping, role: $role, started: $at, result: $result);
        $snapshots[$minute] = $initial->fresh();
    }

    // Assert
    expect($overlap)->toBeFalse()
        ->and($initial->fallback_probe_successes)->toBe(0)
        ->and($snapshots[4]->fallback_probe_successes)->toBe(1)
        ->and($snapshots[4]->fallback_suspended)->toBeTrue()
        ->and($snapshots[5]->fallback_stable_since)->toBeNull()
        ->and($snapshots[6]->fallback_suspended)->toBeTrue()
        ->and($snapshots[6]->fallback_stable_since->equalTo($now->addMinutes(6)))->toBeTrue();
});

it('waits for the full failback window measured from the first capability success', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    config()->set([
        'resilient-storage.health.recovery_threshold' => 5,
        'resilient-storage.health.minimum_stable_seconds' => 300,
        'resilient-storage.health.failback_stable_seconds' => 900,
    ]);
    initializePhaseFourMonitorState();
    $now = CarbonImmutable::parse('2026-09-11 10:00:00');
    $states = app(StorageStateManager::class);
    $states->setFallbackReady(phaseFourMonitorMapping(), expectedEpoch: 1, ready: true);
    $states->failOver(phaseFourMonitorMapping(), expectedEpoch: 2);
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: 'documents-primary', at: $now->subMinute());
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->andReturn(HealthProbeResult::healthy());
    Bus::fake();
    $jobs = app(StorageJobDispatcher::class);

    // Act
    for ($minute = 0; $minute <= 15; $minute++) {
        setStorageTestNow($now->addMinutes($minute));
        (new MonitorStorageHealth('documents'))->handle($probe, $states, $jobs);
        if ($minute === 14) {
            Bus::assertNotDispatched(FinalizeStorageRecovery::class);
        }
    }
    $state = $states->current('documents');

    // Assert
    expect($state->recoveryStartedAt->equalTo($now->addMinutes(5)))->toBeTrue()
        ->and($state->activeBackend)->toBe('documents-fallback');
    Bus::assertDispatchedTimes(FinalizeStorageRecovery::class, 1);
});
