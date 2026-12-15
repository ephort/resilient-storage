<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Replication\RcloneReplicationExecutor;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Ephort\ResilientStorage\Support\StorageSweep;
use Ephort\ResilientStorage\Tests\Support\RcloneProcessFixture;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Event;

beforeEach(function (): void {
    if (! function_exists('posix_kill') || PHP_OS_FAMILY === 'Windows') {
        $this->markTestSkipped('Real process signals require POSIX.');
    }

    $this->processFixture = new RcloneProcessFixture;
    foreach (['source', 'target'] as $name) {
        config()->set("filesystems.disks.{$name}", [
            'driver' => 's3',
            'bucket' => 'bucket',
            'key' => 'test-only-key',
            'secret' => 'test-only-secret',
        ]);
        config()->set("resilient-storage.visibility.backends.{$name}", [
            'strategy' => 'bucket-policy-managed',
            'visibility' => 'private',
        ]);
    }
    config()->set([
        'filesystems.disks.documents' => [
            'driver' => 'resilient',
            'preferred' => 'source',
            'fallback' => 'target',
        ],
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.wait_seconds' => 0,
        'resilient-storage.locks.ttl_seconds' => 30,
        'resilient-storage.timeouts.process' => 5,
        'resilient-storage.timeouts.process_idle' => 5,
        'resilient-storage.timeouts.lease' => 10,
        'resilient-storage.standby.timeout' => 1,
        'resilient-storage.queue.max_attempts' => 3,
        'resilient-storage.retry_backoff' => [1],
    ]);
    app()->instance(ReplicationExecutor::class, new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        processTimeout: 5,
        processIdleTimeout: 5,
    ));
});

afterEach(function (): void {
    if (isset($this->processFixture)) {
        $this->processFixture->close();
    }
});

function pendingInterruptedCopy(
    string $contents = 'interrupted content',
    ReplicationOperationType $type = ReplicationOperationType::Copy,
): StorageMutation {
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'interrupted.txt',
        type: $type,
        checksum: $type === ReplicationOperationType::Copy ? hash('sha256', $contents) : null,
        objectMetadata: ['content_type' => 'text/plain', 'visibility' => 'private'],
        at: CarbonImmutable::now(),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied($mutation->operationUuid, $mapping, 'source', CarbonImmutable::now());
    $outbox->markPending(uuid: $mutation->operationUuid, sanitizedError: null, availableAt: CarbonImmutable::now());

    return $mutation;
}

it('keeps a real signaled replication process retryable', function (int $signal): void {
    // Arrange: only this test-owned child receives a signal; no HTTP calls.
    $this->processFixture->signalOn(command: 'check', signal: $signal);

    // Act: Laravel/Symfony actually launch and wait for the signaled child.
    $result = app(ReplicationExecutor::class)->verifyOneWay('source', 'target', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->message)->toContain('signal')
        ->and($result->retryable)->toBeTrue();
})->with(['SIGHUP' => [1], 'SIGINT' => [2], 'SIGTERM' => [15], 'SIGKILL' => [9]]);

it('sweeps and completes the original interrupted copy even after a target write', function (bool $afterWrite): void {
    // Arrange
    $this->migratePackageDatabase();
    setStorageTestNow('2026-12-11 10:00:00');
    $mutation = pendingInterruptedCopy();
    $this->processFixture->putSource('interrupted.txt', 'interrupted content');
    $this->processFixture->signalOn(command: 'copyto', afterWrite: $afterWrite);
    $outbox = app(ReplicationOutbox::class);
    $executor = app(ReplicationExecutor::class);
    Event::fake([StorageReplicationPermanentlyFailed::class]);
    $job = (new ReplicateStorageOperation($mutation->operationUuid))->withFakeQueueInteractions();

    // Act: interrupt a real copy process; then simulate a lost Redis delivery.
    $job->handle($outbox, $executor, app('events'));
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert: the interruption did not permanently fail or complete the copy.
    $job->assertReleased(1);
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->attempts)->toBe(1)
        ->and($operation->lease_token)->toBeNull()
        ->and($operation->completed_at)->toBeNull()
        ->and($this->processFixture->targetContents('interrupted.txt'))
        ->toBe($afterWrite ? 'interrupted content' : null);

    // Act: normal maintenance redispatches that same durable operation.
    Bus::fake([ReplicateStorageOperation::class]);
    setStorageTestNow(CarbonImmutable::now()->addSeconds(2));
    app(StorageSweep::class)->run(CarbonImmutable::now(), 10);
    Bus::assertNotDispatched(ReplicateStorageOperation::class);
    setStorageTestNow(CarbonImmutable::instance($operation->dispatch_until));
    $sweep = app(StorageSweep::class)->run(CarbonImmutable::now(), 10);
    Bus::assertDispatched(ReplicateStorageOperation::class, fn ($job) => $job->operationUuid === $mutation->operationUuid);
    $replacement = Bus::dispatched(ReplicateStorageOperation::class)->sole();
    $replacement->handle($outbox, $executor);
    $operation->refresh();

    // Assert: identity, bytes, original UUID and generation all survive retry.
    expect($sweep->replicationJobsDispatched)->toBe(1)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->attempts)->toBe(2)
        ->and($operation->generation)->toBe(1)
        ->and(ReplicationOperation::query()->count())->toBe(1)
        ->and($this->processFixture->targetContents('interrupted.txt'))->toBe('interrupted content')
        ->and($this->processFixture->targetMetadata('interrupted.txt'))->toMatchArray([
            'resilient-operation-uuid' => $mutation->operationUuid,
            'resilient-generation' => '1',
            'resilient-checksum' => hash('sha256', 'interrupted content'),
        ])
        ->and($outbox->hasUnfinishedWork('documents'))->toBeFalse();
    Event::assertNotDispatched(StorageReplicationPermanentlyFailed::class);
})->with(['before writing' => [false], 'after final target write' => [true]]);

it('bounds retries for repeatedly signaled copies', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    setStorageTestNow('2026-12-11 10:00:00');
    $mutation = pendingInterruptedCopy();
    $this->processFixture->putSource('interrupted.txt', 'interrupted content');
    Event::fake([StorageReplicationPermanentlyFailed::class]);

    // Act / Assert: interruptions use, rather than bypass, the attempt budget.
    for ($attempt = 1; $attempt <= 3; $attempt++) {
        $this->processFixture->signalOn('copyto');
        $job = (new ReplicateStorageOperation($mutation->operationUuid))->withFakeQueueInteractions();
        $job->handle(app(ReplicationOutbox::class), app(ReplicationExecutor::class), app('events'));
        $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);
        expect($operation->attempts)->toBe($attempt);

        if ($attempt < 3) {
            $job->assertReleased(1);
            expect($operation->status)->toBe(ReplicationStatus::Pending);
            setStorageTestNow(CarbonImmutable::now()->addSecond());
        } else {
            $job->assertNotReleased();
            expect($operation->status)->toBe(ReplicationStatus::Failed)
                ->and($operation->lease_token)->toBeNull();
        }
    }

    Event::assertDispatchedTimes(StorageReplicationPermanentlyFailed::class, 1);
});

it('fences interrupted copies after a newer write or tombstone', function (ReplicationOperationType $type): void {
    // Arrange
    $this->migratePackageDatabase();
    setStorageTestNow('2026-12-11 10:00:00');
    $old = pendingInterruptedCopy();
    $this->processFixture->putSource('interrupted.txt', 'interrupted content');
    $this->processFixture->signalOn(command: 'copyto', afterWrite: true);
    $outbox = app(ReplicationOutbox::class);
    $executor = app(ReplicationExecutor::class);
    $job = (new ReplicateStorageOperation($old->operationUuid))->withFakeQueueInteractions();
    $job->handle($outbox, $executor);
    $job->assertReleased(1);

    // Act: apply a newer generation, then redeliver the old interrupted job.
    $new = pendingInterruptedCopy(contents: 'newer content', type: $type);
    $this->processFixture->putSource('interrupted.txt', 'newer content');
    (new ReplicateStorageOperation($new->operationUuid))->handle($outbox, $executor);
    setStorageTestNow(CarbonImmutable::now()->addSecond());
    (new ReplicateStorageOperation($old->operationUuid))->handle($outbox, $executor);

    // Assert
    expect(ReplicationOperation::query()->findOrFail($old->operationUuid)->status)->toBe(ReplicationStatus::Superseded)
        ->and(ReplicationOperation::query()->findOrFail($new->operationUuid)->status)->toBe(ReplicationStatus::Completed)
        ->and($this->processFixture->targetContents('interrupted.txt'))
        ->toBe($type === ReplicationOperationType::Delete ? null : 'newer content')
        ->and($outbox->isTombstoned('documents', 'interrupted.txt'))->toBe($type === ReplicationOperationType::Delete);
})->with(['new write' => [ReplicationOperationType::Copy], 'tombstone' => [ReplicationOperationType::Delete]]);

it('recovers an abandoned lease with uncertain target side effects and fences its old owner', function (): void {
    // Arrange: model worker loss after its child wrote, before durable completion.
    $this->migratePackageDatabase();
    setStorageTestNow('2026-12-11 10:00:00');
    $mutation = pendingInterruptedCopy();
    $this->processFixture->putSource('interrupted.txt', 'interrupted content');
    $this->processFixture->signalOn(command: 'copyto', signal: 9, afterWrite: true);
    $outbox = app(ReplicationOutbox::class);
    $lease = $outbox->claim($mutation->operationUuid, CarbonImmutable::now());
    $executor = app(ReplicationExecutor::class);
    $interrupted = $executor->copyObject(
        sourceDisk: 'source',
        targetDisk: 'target',
        path: 'interrupted.txt',
        expectedIdentity: new ReplicationIdentity(
            generation: 1,
            checksum: hash('sha256', 'interrupted content'),
            contentType: 'text/plain',
            visibility: 'private',
            operationUuid: $mutation->operationUuid,
        ),
    );
    expect($interrupted->successful)->toBeFalse()
        ->and($interrupted->retryable)->toBeTrue()
        ->and($this->processFixture->targetContents('interrupted.txt'))->toBe('interrupted content');

    // Act: no retry/release was persisted by the lost worker; sweep after expiry.
    setStorageTestNow($lease->expiresAt->addSecond());
    Bus::fake([ReplicateStorageOperation::class]);
    $sweep = app(StorageSweep::class)->run(CarbonImmutable::now(), 10);
    $replacement = Bus::dispatched(ReplicateStorageOperation::class)->sole();
    $replacement->handle($outbox, $executor);

    // Assert: same operation recovered, expired owner cannot complete again.
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);
    expect($sweep->replicationJobsDispatched)->toBe(1)
        ->and($replacement->operationUuid)->toBe($mutation->operationUuid)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->attempts)->toBe(2)
        ->and($operation->generation)->toBe(1)
        ->and(ReplicationOperation::query()->count())->toBe(1)
        ->and(fn () => $outbox->applyAndComplete($lease, fn () => test()->fail('Expired owner must not execute.')))
        ->toThrow(OperationLeaseLostException::class);
});

it('retries an interrupted delete without clearing its tombstone', function (bool $afterWrite): void {
    // Arrange
    $this->migratePackageDatabase();
    setStorageTestNow('2026-12-11 10:00:00');
    $copy = pendingInterruptedCopy();
    $this->processFixture->putSource('interrupted.txt', 'interrupted content');
    $outbox = app(ReplicationOutbox::class);
    $executor = app(ReplicationExecutor::class);
    (new ReplicateStorageOperation($copy->operationUuid))->handle($outbox, $executor);
    $delete = pendingInterruptedCopy(type: ReplicationOperationType::Delete);
    $this->processFixture->signalOn(command: 'deletefile', afterWrite: $afterWrite);
    $job = (new ReplicateStorageOperation($delete->operationUuid))->withFakeQueueInteractions();

    // Act / Assert: deletion may or may not have reached the target.
    $job->handle($outbox, $executor);
    $job->assertReleased(1);
    expect(ReplicationOperation::query()->findOrFail($delete->operationUuid)->status)->toBe(ReplicationStatus::Pending)
        ->and($outbox->isTombstoned('documents', 'interrupted.txt'))->toBeTrue();

    // Act: redeliver the same durable delete after its backoff.
    setStorageTestNow(CarbonImmutable::now()->addSeconds(2));
    (new ReplicateStorageOperation($delete->operationUuid))->handle($outbox, $executor);

    // Assert
    $operation = ReplicationOperation::query()->findOrFail($delete->operationUuid);
    expect($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->generation)->toBe(2)
        ->and($operation->attempts)->toBe(2)
        ->and($this->processFixture->targetContents('interrupted.txt'))->toBeNull()
        ->and($outbox->isTombstoned('documents', 'interrupted.txt'))->toBeTrue();
})->with(['before removal' => [false], 'after removal' => [true]]);
