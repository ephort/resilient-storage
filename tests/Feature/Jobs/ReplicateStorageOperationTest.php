<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Event;
use Mockery\MockInterface;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.ttl_seconds' => 90,
        'resilient-storage.locks.wait_seconds' => 0,
        'resilient-storage.timeouts.process' => 20,
        'resilient-storage.timeouts.lease' => 30,
        'resilient-storage.queue.max_attempts' => 3,
        'resilient-storage.retry_backoff' => [17, 31, 63],
    ]);
});

function initializePhaseFourReplicationState(): void
{
    FailoverState::query()->create([
        'logical_disk' => 'documents',
        'preferred_backend' => 'documents-primary',
        'fallback_backend' => 'documents-fallback',
        'active_backend' => 'documents-primary',
        'epoch' => 4,
    ]);
}

function phaseFourReplicationOutbox(): ReplicationOutbox
{
    return app(ReplicationOutbox::class);
}

function phaseFourReplicationMapping(): LogicalDiskMapping
{
    return LogicalDiskMapping::fromArray('documents', [
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
    ]);
}

/** @param array<string, mixed> $metadata */
function phaseFourPendingOperation(
    ReplicationOperationType $type,
    string $path,
    array $metadata = [],
    ?CarbonImmutable $availableAt = null,
): StorageMutation {
    $at = CarbonImmutable::parse('2026-09-11 09:00:00');
    $outbox = phaseFourReplicationOutbox();
    $mapping = phaseFourReplicationMapping();
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: $path,
        type: $type,
        checksum: $type === ReplicationOperationType::Copy ? str_repeat('a', 64) : null,
        objectMetadata: $metadata,
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: $mapping,
        backend: 'documents-primary',
        at: $at,
    );
    $outbox->markPending(
        uuid: $mutation->operationUuid,
        sanitizedError: null,
        availableAt: $availableAt ?? $at,
    );

    return $mutation;
}

it('copies an object with its expected identity and completes the durable operation', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $mutation = phaseFourPendingOperation(
        type: ReplicationOperationType::Copy,
        path: 'reports/annual.pdf',
        metadata: [
            'content_type' => 'application/pdf',
            'visibility' => 'private',
            'metadata' => [
                'cache-control' => 'max-age=3600',
                'downloads' => 12,
                'ratio' => 1.5,
                'encrypted' => true,
                'nullable' => null,
                'nested' => ['not' => 'forwarded'],
            ],
        ],
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')
        ->once()
        ->withArgs(function (string $source, string $target, string $path, ReplicationIdentity $identity): bool {
            return $source === 'documents-primary'
                && $target === 'documents-fallback'
                && $path === 'reports/annual.pdf'
                && $identity->generation === 1
                && $identity->checksum === str_repeat('a', 64)
                && $identity->contentType === 'application/pdf'
                && $identity->visibility === 'private'
                && $identity->metadata == [
                    'cache-control' => 'max-age=3600',
                    'downloads' => 12,
                    'ratio' => 1.5,
                    'encrypted' => true,
                    'nullable' => null,
                ];
        })
        ->andReturn(ReplicationResult::success('copied'));
    $executor->shouldNotReceive('deleteObject');

    // Act
    (new ReplicateStorageOperation($mutation->operationUuid))->handle(phaseFourReplicationOutbox(), $executor);
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->attempts)->toBe(1)
        ->and($operation->target_applied_at?->equalTo(CarbonImmutable::now()))->toBeTrue()
        ->and($operation->completed_at?->equalTo(CarbonImmutable::now()))->toBeTrue()
        ->and($operation->lease_token)->toBeNull();
});

it('deletes an object at the expected generation and completes the durable operation', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $mutation = phaseFourPendingOperation(ReplicationOperationType::Delete, 'obsolete/file.txt');
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('copyObject');
    $executor->shouldReceive('deleteObject')
        ->once()
        ->with('documents-fallback', 'obsolete/file.txt', 1)
        ->andReturn(ReplicationResult::success('deleted'));

    // Act
    (new ReplicateStorageOperation($mutation->operationUuid))->handle(phaseFourReplicationOutbox(), $executor);

    // Assert
    expect(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->status)
        ->toBe(ReplicationStatus::Completed);
});

it('durably returns transient failures to pending with the configured backoff', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $now = CarbonImmutable::parse('2026-09-11 10:00:00');
    setStorageTestNow($now);
    $mutation = phaseFourPendingOperation(ReplicationOperationType::Copy, 'retry/transient.txt');
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')
        ->once()
        ->andReturn(ReplicationResult::failure('remote temporarily unavailable', retryable: true));
    $job = (new ReplicateStorageOperation($mutation->operationUuid))->withFakeQueueInteractions();

    // Act
    $job->handle(phaseFourReplicationOutbox(), $executor);
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    $job->assertReleased(17);
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->attempts)->toBe(1)
        ->and($operation->available_at?->equalTo($now->addSeconds(17)))->toBeTrue()
        ->and($operation->last_error)->toBe('remote temporarily unavailable')
        ->and($operation->lease_token)->toBeNull()
        ->and(phaseFourReplicationOutbox()->hasUnfinishedWork('documents'))->toBeTrue();
});

it('retains a permanent failure without releasing the queue job', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    config()->set('filesystems.disks.documents-primary.secret', 'executor-secret');
    $mutation = phaseFourPendingOperation(ReplicationOperationType::Copy, 'failed/permanent.txt');
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')
        ->once()
        ->andReturn(ReplicationResult::failure('checksum mismatch executor-secret', retryable: false));
    $job = (new ReplicateStorageOperation($mutation->operationUuid))->withFakeQueueInteractions();
    Event::fake();

    // Act
    $job->handle(phaseFourReplicationOutbox(), $executor, app(EventDispatcher::class));
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    $job->assertNotReleased();
    expect($operation->status)->toBe(ReplicationStatus::Failed)
        ->and($operation->last_error)->toBe('checksum mismatch [redacted]')
        ->and($operation->available_at)->toBeNull()
        ->and($operation->lease_token)->toBeNull()
        ->and(phaseFourReplicationOutbox()->hasUnfinishedWork('documents'))->toBeTrue();
    Event::assertDispatched(
        StorageReplicationPermanentlyFailed::class,
        fn (StorageReplicationPermanentlyFailed $event): bool => $event->operationUuid === $mutation->operationUuid
            && $event->backendRole === BackendRole::Fallback
            && $event->epoch === 4
            && $event->context['reason'] === 'checksum mismatch [redacted]',
    );
});

it('recovers an expired processing lease and completes on a new attempt', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $claimedAt = CarbonImmutable::parse('2026-09-11 10:00:00');
    $mutation = phaseFourPendingOperation(ReplicationOperationType::Copy, 'leases/recover.txt');
    $expiredLease = phaseFourReplicationOutbox()->claim($mutation->operationUuid, $claimedAt);
    setStorageTestNow($expiredLease->expiresAt);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')
        ->once()
        ->andReturn(ReplicationResult::success('recovered'));

    // Act
    (new ReplicateStorageOperation($mutation->operationUuid))->handle(phaseFourReplicationOutbox(), $executor);
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->attempts)->toBe(2)
        ->and($operation->completed_at?->equalTo($expiredLease->expiresAt))->toBeTrue();
});

it('supersedes a stale operation without invoking the executor', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $stale = phaseFourPendingOperation(ReplicationOperationType::Copy, 'versioned/object.txt');
    phaseFourReplicationOutbox()->withPreparedMutation(
        mapping: phaseFourReplicationMapping(),
        path: $stale->path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('b', 64),
        objectMetadata: [],
        at: CarbonImmutable::now(),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldNotReceive('copyObject');
    $executor->shouldNotReceive('deleteObject');

    // Act
    (new ReplicateStorageOperation($stale->operationUuid))->handle(phaseFourReplicationOutbox(), $executor);

    // Assert
    expect(ReplicationOperation::query()->findOrFail($stale->operationUuid)->status)
        ->toBe(ReplicationStatus::Superseded)
        ->and(ObjectState::query()->where('path', $stale->path)->firstOrFail()->generation)->toBe(2);
});

it('serializes only scalar job state without an operation model snapshot', function (): void {
    // Arrange
    $operationUuid = '0199412a-8d00-7000-8000-000000000001';
    $job = new ReplicateStorageOperation($operationUuid);

    // Act
    $serialized = serialize($job);
    $restored = unserialize($serialized);

    // Assert
    expect($restored)->toBeInstanceOf(ReplicateStorageOperation::class)
        ->and($restored->operationUuid)->toBe($operationUuid)
        ->and($restored->tries)->toBeInt()
        ->and($restored->timeout)->toBeInt()
        ->and($serialized)->not->toContain(ReplicationOperation::class);
});

it('records and emits a queue-level replication failure', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $mutation = phaseFourPendingOperation(ReplicationOperationType::Copy, 'failed/queue.txt');
    Event::fake();

    // Act
    (new ReplicateStorageOperation($mutation->operationUuid))->failed(new RuntimeException('worker exhausted'));
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($operation->last_error)->toBe(RuntimeException::class)
        ->and($operation->status)->toBe(ReplicationStatus::Pending);
    Event::assertNotDispatched(StorageReplicationPermanentlyFailed::class);
    Event::assertDispatched(
        StorageMaintenanceFailed::class,
        fn (StorageMaintenanceFailed $event): bool => $event->logicalDisk === 'documents'
            && $event->reason === RuntimeException::class,
    );
});

it('waits through a prolonged outage on the final execution attempt and resumes without changing authority', function (bool $reverse): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $source = $reverse ? 'documents-fallback' : 'documents-primary';
    $target = phaseFourReplicationMapping()->oppositeOf($source);
    FailoverState::query()->update(['active_backend' => $source]);
    config()->set([
        'filesystems.disks.documents' => ['driver' => 'resilient', 'preferred' => 'documents-primary', 'fallback' => 'documents-fallback', 'automatic_failback' => false],
        'filesystems.disks.documents-primary' => ['driver' => 'local'],
        'filesystems.disks.documents-fallback' => ['driver' => 'local'],
        'resilient-storage.queue.max_attempts' => 2,
    ]);
    $at = CarbonImmutable::parse('2026-09-11 10:00:00');
    setStorageTestNow($at);
    $outbox = phaseFourReplicationOutbox();
    $mapping = phaseFourReplicationMapping();
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping, path: 'recover.txt', type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64), objectMetadata: [], at: $at,
        callback: fn (StorageMutation $mutation) => $mutation,
    );
    $uuid = $mutation->operationUuid;
    $outbox->markAuthoritativeApplied(uuid: $uuid, mapping: $mapping, backend: $source, at: $at);
    $outbox->markPending(uuid: $uuid, sanitizedError: null, availableAt: $at);
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->times(3)->andReturn(
        ReplicationResult::failure('individual failure', retryable: true),
        ReplicationResult::failure('transport failure', retryable: true, unavailable: true, unavailableBackend: $target),
        ReplicationResult::success('reconciled'),
    );
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->times(12)->andReturn(HealthProbeResult::healthy());
    Bus::fake();
    Event::fake([StorageReplicationPermanentlyFailed::class]);

    // Act: a duplicate delivery and the sweep cannot spend the remaining attempt.
    (new ReplicateStorageOperation($uuid))->handle($outbox, $executor);
    setStorageTestNow($at->addSeconds(17));
    $job = (new ReplicateStorageOperation($uuid))->withFakeQueueInteractions();
    $job->handle($outbox, $executor, app(EventDispatcher::class));
    setStorageTestNow($at->addDays(100));
    (new ReplicateStorageOperation($uuid))->handle($outbox, $executor);
    $outbox->pruneCompletedBefore(CarbonImmutable::now()->subDays(30), 100);
    $this->artisan('resilient-storage:sweep')->assertSuccessful();

    // Assert
    $job->assertNotReleased();
    $row = ReplicationOperation::findOrFail($uuid);
    expect($row->status)->toBe(ReplicationStatus::Pending)
        ->and($row->attempts)->toBe(2)->and($row->execution_failures)->toBe(1)
        ->and($row->lease_token)->toBeNull()->and($outbox->hasUnfinishedWork('documents'))->toBeTrue();
    Bus::assertNotDispatched(ReplicateStorageOperation::class);
    Event::assertNotDispatched(StorageReplicationPermanentlyFailed::class);

    // Act: five successes in four minutes are insufficient. The sixth spans five minutes.
    foreach (range(0, 5) as $minute) {
        setStorageTestNow($at->addDays(100)->addMinutes($minute));
        (new MonitorStorageHealth('documents'))->handle($probe, app(StorageStateManager::class), app(StorageJobDispatcher::class));
        $this->artisan('resilient-storage:sweep')->assertSuccessful();
        if ($minute < 5) {
            Bus::assertNotDispatched(ReplicateStorageOperation::class);
        }
    }
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    Bus::assertDispatchedTimes(ReplicateStorageOperation::class, 1);
    $resumed = Bus::dispatched(ReplicateStorageOperation::class)->sole();
    $resumed->handle($outbox, $executor);

    // Assert
    expect($resumed->operationUuid)->toBe($uuid)
        ->and($row->refresh()->status)->toBe(ReplicationStatus::Completed)
        ->and($row->generation)->toBe(1)->and($row->attempts)->toBe(3)
        ->and($row->execution_failures)->toBe(1)
        ->and(FailoverState::query()->sole()->active_backend)->toBe($source);
})->with(['primary to fallback' => false, 'fallback to primary' => true]);

it('rechecks suspension after claim and leaves deletes independent of the copy source', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $copy = phaseFourPendingOperation(ReplicationOperationType::Copy, 'claim-race.txt');
    $delete = phaseFourPendingOperation(ReplicationOperationType::Delete, 'old.txt');
    $outbox = phaseFourReplicationOutbox();
    $at = CarbonImmutable::now();
    $lease = $outbox->claim($copy->operationUuid, $at);

    // Act
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: 'documents-primary', at: $at);

    // Assert
    expect(fn () => $outbox->applyAndComplete($lease, fn () => throw new LogicException('unexpected I/O')))
        ->toThrow(OperationLeaseLostException::class)
        ->and($outbox->dispatchableUuids($at, 1))->toBe([$delete->operationUuid])
        ->and(ReplicationOperation::findOrFail($copy->operationUuid)->execution_failures)->toBe(0);
});

it('keeps queue delivery limits separate and waits for probes on an ambiguous outage', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $at = CarbonImmutable::parse('2026-09-11 10:00:00');
    setStorageTestNow($at);
    $uuid = phaseFourPendingOperation(ReplicationOperationType::Copy, 'ambiguous.txt')->operationUuid;
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->twice()->andReturn(
        ReplicationResult::failure('unknown', retryable: true),
        ReplicationResult::failure('confirmed transport failure', retryable: true, unavailable: true),
    );
    $job = (new ReplicateStorageOperation($uuid))->withFakeQueueInteractions();
    $job->tries = 1;

    // Act
    $job->handle(phaseFourReplicationOutbox(), $executor);
    setStorageTestNow($at->addSeconds(17));
    (new ReplicateStorageOperation($uuid))->handle(phaseFourReplicationOutbox(), $executor);

    // Assert
    $state = FailoverState::query()->sole();
    expect($state->preferred_suspended)->toBeTrue()
        ->and($state->fallback_suspended)->toBeTrue()
        ->and($state->preferred_consecutive_failures)->toBe(0)
        ->and($state->fallback_consecutive_failures)->toBe(0)
        ->and(ReplicationOperation::findOrFail($uuid)->execution_failures)->toBe(1);
});

it('charges a local exception code without suspending either transfer endpoint', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $at = CarbonImmutable::parse('2026-09-11 10:00:00');
    setStorageTestNow($at);
    FailoverState::query()->update([
        'fallback_catch_up_limit' => 1, 'fallback_last_probe_at' => $at,
        'fallback_stable_since' => $at->subMinutes(5), 'fallback_probe_successes' => 6,
    ]);
    $uuid = phaseFourPendingOperation(ReplicationOperationType::Copy, 'local.txt')->operationUuid;
    phaseFourPendingOperation(ReplicationOperationType::Copy, 'other.txt');
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->once()->andThrow(new RuntimeException('local failure', 500));
    $job = (new ReplicateStorageOperation($uuid))->withFakeQueueInteractions();
    $outbox = phaseFourReplicationOutbox();

    // Act
    $job->handle($outbox, $executor);

    // Assert: the delayed delivery owns the only slot until its reservation expires.
    $job->assertReleased(17);
    $state = FailoverState::query()->sole();
    expect($state->preferred_suspended)->toBeFalse()
        ->and($state->fallback_suspended)->toBeFalse()
        ->and(ReplicationOperation::findOrFail($uuid)->execution_failures)->toBe(1)
        ->and($outbox->dispatchableUuids($at->addSeconds(17), 10))->toBe([])
        ->and($outbox->dispatchableUuids($at->addSeconds(77), 10))->toHaveCount(1);
});

it('attributes a permanent source mismatch to the source role', function (bool $reverse): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $uuid = phaseFourPendingOperation(ReplicationOperationType::Copy, 'checksum.txt')->operationUuid;
    $source = $reverse ? 'documents-fallback' : 'documents-primary';
    ReplicationOperation::query()->whereKey($uuid)->update([
        'source_backend' => $source, 'authoritative_backend' => $source,
        'target_backend' => phaseFourReplicationMapping()->oppositeOf($source),
    ]);
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->once()->andReturn(ReplicationResult::failure(
        'checksum mismatch', retryable: false, affectedBackend: $source,
    ));
    Event::fake();

    // Act
    (new ReplicateStorageOperation($uuid))->handle(phaseFourReplicationOutbox(), $executor, app(EventDispatcher::class));

    // Assert
    Event::assertDispatched(StorageReplicationPermanentlyFailed::class, fn ($event) => $event->backendRole === ($reverse ? BackendRole::Fallback : BackendRole::Preferred));
})->with([false, true]);

it('backs off throttled transfers before suspending only the affected role', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    initializePhaseFourReplicationState();
    $uuid = phaseFourPendingOperation(ReplicationOperationType::Copy, 'slowdown.txt')->operationUuid;
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->times(3)->andReturn(ReplicationResult::failure(
        'slow down', retryable: true, cause: ProviderFailure::Throttled, affectedBackend: 'documents-fallback',
    ));

    // Act
    foreach ([0, 17, 48] as $seconds) {
        setStorageTestNow(CarbonImmutable::parse('2026-09-11 10:00:00')->addSeconds($seconds));
        $job = (new ReplicateStorageOperation($uuid))->withFakeQueueInteractions();
        $job->handle(phaseFourReplicationOutbox(), $executor);
        if ($seconds < 48) {
            $job->assertReleased($seconds === 0 ? 17 : 31);
        }
    }

    // Assert
    $job->assertNotReleased();
    $state = FailoverState::query()->sole();
    expect($state->fallback_suspended)->toBeTrue()
        ->and($state->preferred_suspended)->toBeFalse()
        ->and(ReplicationOperation::findOrFail($uuid)->execution_failures)->toBe(2);
});

it('upgrades pending claims conservatively and preserves queued UUIDs and failed history', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    $migration = require dirname(__DIR__, 3).'/database/migrations/2026_12_14_000007_add_resilient_storage_replication_budget.php';
    $migration->down();
    initializePhaseFourReplicationState();
    setStorageTestNow('2026-09-11 10:00:00');
    $uuid = phaseFourPendingOperation(ReplicationOperationType::Copy, 'upgrade.txt')->operationUuid;
    $failed = phaseFourPendingOperation(ReplicationOperationType::Delete, 'history.txt')->operationUuid;
    ReplicationOperation::query()->whereKey($uuid)->update(['attempts' => 2]);
    ReplicationOperation::query()->whereKey($failed)->update(['attempts' => 3, 'status' => 'failed']);
    $payload = serialize(new ReplicateStorageOperation($uuid));
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('copyObject')->once()->andReturn(ReplicationResult::failure('unknown', retryable: true));

    // Act
    $migration->up();
    unserialize($payload)->handle(phaseFourReplicationOutbox(), $executor);

    // Assert
    $row = ReplicationOperation::findOrFail($uuid);
    expect($row->status)->toBe(ReplicationStatus::Failed)
        ->and($row->execution_failures)->toBe(3)
        ->and(ReplicationOperation::findOrFail($failed)->status)->toBe(ReplicationStatus::Failed)
        ->and(phaseFourReplicationOutbox()->dispatchableUuids(CarbonImmutable::now(), 10))->toBe([]);
});
