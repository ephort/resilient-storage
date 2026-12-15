<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Filesystem\ReplayableContent;
use Ephort\ResilientStorage\Filesystem\StorageCoordinator;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Storage;
use Illuminate\Support\Str;
use League\Flysystem\Config;
use Mockery\MockInterface;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.ttl_seconds' => 60,
        'resilient-storage.timeouts.process' => 10,
        'resilient-storage.timeouts.lease' => 30,
        'filesystems.disks' => [
            'documents' => [
                'driver' => 'resilient',
                'preferred' => 'documents-primary',
                'fallback' => 'documents-fallback',
            ],
            'documents-primary' => ['driver' => 'local'],
            'documents-fallback' => ['driver' => 'local'],
        ],
    ]);

    $this->migratePackageDatabase();
});

it('redispatches committed pending work and processing work with an expired lease', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    $pending = createSweepOperation($outbox, $mapping, 'pending.txt', $now->subHour());
    $expired = createSweepOperation($outbox, $mapping, 'expired.txt', $now->subHour());
    $outbox->claim($expired->operationUuid, $now->subMinute());
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();

    // Assert
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn (ReplicateStorageOperation $job): bool => $job->operationUuid === $pending->operationUuid,
    );
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn (ReplicateStorageOperation $job): bool => $job->operationUuid === $expired->operationUuid,
    );
    Bus::assertDispatchedTimes(ReplicateStorageOperation::class, 2);

    expect(ReplicationOperation::query()->findOrFail($expired->operationUuid)->lease_expires_at?->isPast())
        ->toBeTrue();
});

it('does not redispatch operator-blocked recovery', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    config()->set('resilient-storage.health.recovery_threshold', 1);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    $states = app(StorageStateManager::class);
    $states->initialize($mapping);
    $states->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);
    $states->failOver($mapping, expectedEpoch: 2);
    setStorageTestNow($now);
    FailoverState::query()->update(['preferred_probe_successes' => 16, 'preferred_stable_since' => $now->subMinutes(15), 'preferred_last_probe_at' => $now]);
    $states->beginRecovery($mapping, expectedEpoch: 3, at: $now);
    $states->beginVerification('documents', expectedEpoch: 4);
    $states->recordVerificationFailed('documents', expectedEpoch: 4, retryable: false);
    expect($states->current('documents')->recoveryPhase)->toBe(RecoveryPhase::Blocked);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();

    // Assert
    Bus::assertNotDispatched(FinalizeStorageRecovery::class);
});

it('treats a cancelled upload as absent until a later upload succeeds', function (bool $previouslyDeleted): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now->subMinutes(2));
    config()->set('resilient-storage.timeouts.preparing_grace', 60);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    $coordinator = app(StorageCoordinator::class, [
        'mapping' => $mapping,
        'preferred' => Storage::fake('documents-primary')->getAdapter(),
        'fallback' => Storage::fake('documents-fallback')->getAdapter(),
    ]);
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    if ($previouslyDeleted) {
        $coordinator->delete('abandoned.txt');
    }
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'abandoned.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('b', 64),
        objectMetadata: [],
        at: $now->subMinutes(2),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')->twice()->andReturn(ObjectIdentityResult::absent());
    app()->instance(ReplicationExecutor::class, $executor);
    setStorageTestNow($now);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    $object = ObjectState::query()->sole();

    // Assert
    expect($coordinator->fileExists('abandoned.txt'))->toBeFalse()
        ->and($object->generation)->toBe($mutation->generation)
        ->and($object->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($object->checksum)->toBeNull()
        ->and($object->latest_operation_uuid)->toBeNull()
        ->and($object->tombstoned_at?->equalTo($previouslyDeleted ? $now->subMinutes(2) : $now))->toBeTrue();

    // A replacement must advance the generation without rewriting history.
    $coordinator->write(path: 'abandoned.txt', content: ReplayableContent::fromString('replacement'), config: new Config);

    expect($coordinator->fileExists('abandoned.txt'))->toBeTrue()
        ->and($object->refresh()->generation)->toBe($mutation->generation + 1)
        ->and(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->status)->toBe(ReplicationStatus::Cancelled);
})->with(['first upload' => false, 'after deletion' => true]);

it('resumes an abandoned preparation when backend identity metadata matches', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now->subMinutes(2));
    config()->set('resilient-storage.timeouts.preparing_grace', 60);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $checksum = str_repeat('d', 64);
    $mutation = app(ReplicationOutbox::class)->withPreparedMutation(
        mapping: $mapping,
        path: 'interrupted.txt',
        type: ReplicationOperationType::Copy,
        checksum: $checksum,
        objectMetadata: [],
        at: $now->subMinutes(2),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-primary', 'interrupted.txt')
        ->andReturn(ObjectIdentityResult::found($mutation->operationUuid, 1, $checksum));
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-fallback', 'interrupted.txt')
        ->andReturn(ObjectIdentityResult::absent());
    app()->instance(ReplicationExecutor::class, $executor);
    setStorageTestNow($now);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->authoritative_backend)->toBe('documents-primary')
        ->and($operation->source_applied_at?->equalTo($now))->toBeTrue();
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn (ReplicateStorageOperation $job): bool => $job->operationUuid === $mutation->operationUuid,
    );
});

it('resumes an abandoned delete after confirming absence on one backend', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now->subMinutes(2));
    config()->set('resilient-storage.timeouts.preparing_grace', 60);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $mutation = app(ReplicationOutbox::class)->withPreparedMutation(
        mapping: $mapping,
        path: 'interrupted-delete.txt',
        type: ReplicationOperationType::Delete,
        checksum: null,
        objectMetadata: [],
        at: $now->subMinutes(2),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-primary', 'interrupted-delete.txt')
        ->andReturn(ObjectIdentityResult::absent());
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-fallback', 'interrupted-delete.txt')
        ->andReturn(ObjectIdentityResult::found('earlier-operation', 1, str_repeat('f', 64)));
    app()->instance(ReplicationExecutor::class, $executor);
    setStorageTestNow($now);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->authoritative_backend)->toBe('documents-primary')
        ->and($operation->source_applied_at?->equalTo($now))->toBeTrue();
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn (ReplicateStorageOperation $job): bool => $job->operationUuid === $mutation->operationUuid,
    );
});

it('leaves an abandoned preparation blocked when either backend identity cannot be confirmed', function (bool $inspectionFails, bool $primaryAbsent): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now->subMinutes(2));
    config()->set('resilient-storage.timeouts.preparing_grace', 60);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $checksum = str_repeat('e', 64);
    $mutation = app(ReplicationOutbox::class)->withPreparedMutation(
        mapping: $mapping,
        path: 'ambiguous.txt',
        type: ReplicationOperationType::Copy,
        checksum: $checksum,
        objectMetadata: [],
        at: $now->subMinutes(2),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $unconfirmed = $inspectionFails
        ? ObjectIdentityResult::failure('Backend inspection unavailable.')
        : ObjectIdentityResult::found('different-operation', 1, $checksum);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-primary', 'ambiguous.txt')
        ->andReturn($primaryAbsent ? ObjectIdentityResult::absent() : $unconfirmed);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->with('documents-fallback', 'ambiguous.txt')
        ->andReturn($primaryAbsent ? $unconfirmed : ObjectIdentityResult::absent());
    app()->instance(ReplicationExecutor::class, $executor);
    setStorageTestNow($now);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();

    // Assert
    expect(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->status)
        ->toBe(ReplicationStatus::Preparing);
    Bus::assertNotDispatched(ReplicateStorageOperation::class);
})->with([
    'mismatched primary' => [false, false],
    'mismatched fallback' => [false, true],
    'unavailable primary' => [true, false],
    'unavailable fallback' => [true, true],
]);

it('resumes an abandoned current intent after its authoritative write was recorded', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($now->subMinutes(2));
    config()->set('resilient-storage.timeouts.preparing_grace', 60);
    Storage::fake('documents-primary');
    Storage::fake('documents-fallback');
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'authoritative.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('c', 64),
        objectMetadata: [],
        at: $now->subMinutes(2),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    Storage::disk('documents-primary')->put('authoritative.txt', 'authoritative content');
    $outbox->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: $mapping,
        backend: 'documents-primary',
        at: $now->subMinutes(2),
    );
    setStorageTestNow($now);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:sweep')->assertSuccessful();

    // Assert
    expect(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->status)
        ->toBe(ReplicationStatus::Pending);
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn (ReplicateStorageOperation $job): bool => $job->operationUuid === $mutation->operationUuid,
    );
});

it('rotates ambiguous preparations behind confirmed work on another disk at limit one', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 12:00:00');
    $outbox = app(ReplicationOutbox::class);
    $other = LogicalDiskMapping::fromArray('other', ['driver' => 'resilient', 'preferred' => 'other-primary', 'fallback' => 'other-fallback']);
    foreach ([LogicalDiskMapping::fromConfig('documents'), $other] as $i => $mapping) {
        setStorageTestNow($now->subHours(2 - $i));
        app(StorageStateManager::class)->initialize($mapping);
        $intent = $outbox->withPreparedMutation(
            mapping: $mapping, path: 'intent.txt', type: ReplicationOperationType::Copy,
            checksum: str_repeat('a', 64), objectMetadata: [], at: CarbonImmutable::now(),
            callback: fn (StorageMutation $mutation) => $mutation,
        );
    }
    $outbox->markAuthoritativeApplied(uuid: $intent->operationUuid, mapping: $other, backend: $other->preferredBackend, at: CarbonImmutable::now());
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')->twice()->andReturn(ObjectIdentityResult::failure('unknown'));
    app()->instance(ReplicationExecutor::class, $executor);
    Bus::fake();

    // Act
    foreach ([$now, $now->addMinute()] as $at) {
        setStorageTestNow($at);
        $this->artisan('resilient-storage:sweep', ['--limit' => 1])->assertSuccessful();
    }

    // Assert
    expect(Bus::dispatched(ReplicateStorageOperation::class)->sole()->operationUuid)->toBe($intent->operationUuid)
        ->and(ReplicationOperation::query()->where('logical_disk', 'documents')->sole()->status)->toBe(ReplicationStatus::Preparing);
});

it('skips ten thousand suspended obligations before limiting and ramps only after fresh probes', function (): void {
    // Arrange: duplicate a real row in batches, preserving unique object and operation identities.
    $at = CarbonImmutable::parse('2026-09-11 12:00:00');
    setStorageTestNow($at);
    $states = app(StorageStateManager::class);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    $states->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    createSweepOperation($outbox, $mapping, 'seed.txt', $at);
    $object = ObjectState::query()->sole()->getAttributes();
    $operation = ReplicationOperation::query()->sole()->getAttributes();
    foreach (array_chunk(range(2, 10000), 100) as $batch) {
        $objects = $operations = [];
        foreach ($batch as $id) {
            $uuid = (string) Str::uuid();
            $path = "load/{$id}";
            $common = ['path' => $path, 'path_hash' => hash('sha256', $path)];
            $objects[] = [...$object, ...$common, 'id' => $id, 'latest_operation_uuid' => $uuid];
            $operations[] = [...$operation, ...$common, 'storage_object_state_id' => $id, 'uuid' => $uuid];
        }
        ObjectState::query()->insert($objects);
        ReplicationOperation::query()->insert($operations);
    }
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: 'documents-fallback', at: $at);
    $other = LogicalDiskMapping::fromArray('other', ['driver' => 'resilient', 'preferred' => 'other-primary', 'fallback' => 'other-fallback']);
    $states->initialize($other);
    $healthy = createSweepOperation($outbox, $other, 'independent.txt', $at);
    Bus::fake();

    // Act / Assert
    $this->artisan('resilient-storage:sweep', ['--limit' => 1])->assertSuccessful();
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect(Bus::dispatched(ReplicateStorageOperation::class)->sole()->operationUuid)->toBe($healthy->operationUuid);
    $outbox->applyAndComplete($outbox->claim($healthy->operationUuid, $at), fn () => true);
    foreach (range(1, 9) as $minute) {
        $now = $at->addMinutes($minute);
        setStorageTestNow($now);
        $role = BackendRole::Fallback;
        expect($states->reserveProbe($mapping, $role, $now))->toBeTrue();
        $states->finishProbe($mapping, $role, $now, HealthProbeResult::healthy());
        $slots = $minute < 6 ? 0 : 2 ** ($minute - 6);
        $ids = $outbox->dispatchableUuids($now, 100);
        expect($ids)->toHaveCount($slots);
        foreach ($ids as $uuid) {
            $outbox->applyAndComplete($outbox->claim($uuid, $now), fn () => true);
        }
        expect($outbox->dispatchableUuids($now, 100))->toHaveCount($slots);
    }
    ProviderRecovery::suspend(logicalDisk: 'documents', backend: 'documents-fallback', at: $now->addSecond());
    expect($outbox->dispatchableUuids($now->addMinute(), 100))->toBe([])
        ->and(FailoverState::query()->where('logical_disk', 'documents')->value('fallback_catch_up_limit'))->toBe(1);
});

function createSweepOperation(
    ReplicationOutbox $outbox,
    LogicalDiskMapping $mapping,
    string $path,
    CarbonImmutable $at,
): StorageMutation {
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: $path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: [],
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied($mutation->operationUuid, $mapping, $mapping->preferredBackend, $at);
    $outbox->markPending($mutation->operationUuid, null, $at);

    return $mutation;
}
