<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\StorageMutationInsideTransactionException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Database\DatabaseManager;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
    ]);

    $this->migratePackageDatabase();

    FailoverState::query()->create([
        'logical_disk' => 'documents',
        'preferred_backend' => 'documents-primary',
        'fallback_backend' => 'documents-fallback',
        'active_backend' => 'documents-primary',
        'epoch' => 7,
    ]);
});

function replicationOutbox(): ReplicationOutbox
{
    return app(ReplicationOutbox::class);
}

function replicationMapping(): LogicalDiskMapping
{
    return LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    );
}

function prepareCopyMutation(
    string $path = 'reports/annual.pdf',
    ?CarbonImmutable $at = null,
): StorageMutation {
    return replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: $path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: ['visibility' => 'private'],
        at: $at ?? CarbonImmutable::parse('2026-09-10 10:00:00'),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
}

it('commits mutation intent before invoking the callback outside a transaction', function (): void {
    // Arrange
    $database = app(DatabaseManager::class);
    $callbackTransactionLevel = null;
    $persistedOperation = null;

    // Act
    $result = replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: 'reports/annual.pdf',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: ['visibility' => 'private'],
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
        callback: function (StorageMutation $mutation) use ($database, &$callbackTransactionLevel, &$persistedOperation): array {
            $callbackTransactionLevel = $database->connection()->transactionLevel();
            $persistedOperation = ReplicationOperation::query()->find($mutation->operationUuid);

            return $mutation->identityMetadata();
        },
    );

    // Assert
    expect($callbackTransactionLevel)->toBe(0)
        ->and($persistedOperation)->toBeInstanceOf(ReplicationOperation::class)
        ->and($persistedOperation?->status)->toBe(ReplicationStatus::Preparing)
        ->and($result)->toMatchArray([
            'resilient-generation' => 1,
            'resilient-checksum' => str_repeat('a', 64),
        ]);
});

it('retains committed intent when physical work throws', function (): void {
    // Arrange
    $operationUuid = null;

    // Act
    $act = function () use (&$operationUuid): void {
        replicationOutbox()->withPreparedMutation(
            mapping: replicationMapping(),
            path: 'reports/failing.pdf',
            type: ReplicationOperationType::Copy,
            checksum: str_repeat('b', 64),
            objectMetadata: [],
            at: CarbonImmutable::parse('2026-09-10 10:00:00'),
            callback: function (StorageMutation $mutation) use (&$operationUuid): never {
                $operationUuid = $mutation->operationUuid;

                throw new RuntimeException('physical write failed');
            },
        );
    };

    // Assert
    expect($act)->toThrow(RuntimeException::class, 'physical write failed')
        ->and($operationUuid)->not->toBeNull()
        ->and(ReplicationOperation::query()->find($operationUuid)?->status)->toBe(ReplicationStatus::Preparing)
        ->and(ObjectState::query()->where('path', 'reports/failing.pdf')->value('generation'))->toBe(1);
});

it('rejects an outer transaction before creating mutation intent', function (): void {
    // Arrange
    $connection = app(DatabaseManager::class)->connection();
    $callbackInvoked = false;
    $connection->beginTransaction();

    // Act
    try {
        $act = fn () => replicationOutbox()->withPreparedMutation(
            mapping: replicationMapping(),
            path: 'reports/inside-transaction.pdf',
            type: ReplicationOperationType::Copy,
            checksum: str_repeat('c', 64),
            objectMetadata: [],
            at: CarbonImmutable::parse('2026-09-10 10:00:00'),
            callback: function () use (&$callbackInvoked): void {
                $callbackInvoked = true;
            },
        );

        // Assert
        expect($act)->toThrow(StorageMutationInsideTransactionException::class)
            ->and($callbackInvoked)->toBeFalse()
            ->and(ObjectState::query()->count())->toBe(0)
            ->and(ReplicationOperation::query()->count())->toBe(0);
    } finally {
        $connection->rollBack();
    }
});

it('allocates monotonic generations and supersedes an older intent', function (): void {
    // Arrange
    $first = prepareCopyMutation();

    // Act
    $second = prepareCopyMutation(at: CarbonImmutable::parse('2026-09-10 10:01:00'));
    $superseded = replicationOutbox()->supersedeIfStale($first->operationUuid);
    $object = ObjectState::query()->where('path', $first->path)->firstOrFail();

    // Assert
    expect($first->generation)->toBe(1)
        ->and($second->generation)->toBe(2)
        ->and($object->generation)->toBe(2)
        ->and($object->latest_operation_uuid)->toBe($second->operationUuid)
        ->and($superseded)->toBeTrue()
        ->and(ReplicationOperation::query()->findOrFail($first->operationUuid)->status)
        ->toBe(ReplicationStatus::Superseded);
});

it('creates tombstones and clears them only with a newer copy generation', function (): void {
    // Arrange
    $deletedAt = CarbonImmutable::parse('2026-09-10 11:00:00');

    // Act
    $delete = replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: 'reports/obsolete.pdf',
        type: ReplicationOperationType::Delete,
        checksum: null,
        objectMetadata: [],
        at: $deletedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $tombstone = ObjectState::query()->where('path', $delete->path)->firstOrFail();
    $copy = prepareCopyMutation($delete->path, $deletedAt->addMinute());
    $stillDeleted = $tombstone->fresh();
    replicationOutbox()->markAuthoritativeApplied(
        uuid: $copy->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: $deletedAt->addMinutes(2),
    );
    $restored = $tombstone->fresh();

    // Assert
    expect($delete->desiredState)->toBe(DesiredObjectState::Deleted)
        ->and($tombstone->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($tombstone->checksum)->toBeNull()
        ->and($tombstone->tombstoned_at?->equalTo($deletedAt))->toBeTrue()
        ->and($copy->generation)->toBe(2)
        ->and($stillDeleted->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($restored->desired_state)->toBe(DesiredObjectState::Present)
        ->and($restored->tombstoned_at)->toBeNull();
});

it('requires authoritative confirmation before pending or synchronous completion and is idempotent', function (): void {
    // Arrange
    $mutation = prepareCopyMutation();
    $confirmedAt = CarbonImmutable::parse('2026-09-10 10:01:00');

    // Act
    $pendingBeforeConfirmation = replicationOutbox()->markPending(
        uuid: $mutation->operationUuid,
        sanitizedError: 'temporary',
        availableAt: $confirmedAt,
    );
    $completeBeforeConfirmation = replicationOutbox()->completeSynchronously($mutation->operationUuid, $confirmedAt);
    $firstConfirmation = replicationOutbox()->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: $confirmedAt,
    );
    $secondConfirmation = replicationOutbox()->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: $confirmedAt->addSecond(),
    );
    $firstCompletion = replicationOutbox()->completeSynchronously($mutation->operationUuid, $confirmedAt->addSeconds(2));
    $secondCompletion = replicationOutbox()->completeSynchronously($mutation->operationUuid, $confirmedAt->addSeconds(3));
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($pendingBeforeConfirmation)->toBeFalse()
        ->and($completeBeforeConfirmation)->toBeFalse()
        ->and($firstConfirmation)->toBeTrue()
        ->and($secondConfirmation)->toBeFalse()
        ->and($firstCompletion)->toBeTrue()
        ->and($secondCompletion)->toBeFalse()
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->authoritative_backend)->toBe('documents-primary')
        ->and($operation->source_backend)->toBe('documents-primary')
        ->and($operation->target_backend)->toBe('documents-fallback')
        ->and($operation->source_applied_at?->equalTo($confirmedAt))->toBeTrue();
});

it('marks confirmed work pending and backlog-visible for its state epoch', function (): void {
    // Arrange
    $mutation = prepareCopyMutation();
    replicationOutbox()->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: CarbonImmutable::parse('2026-09-10 10:01:00'),
    );
    $availableAt = CarbonImmutable::parse('2026-09-10 10:05:00');

    // Act
    $marked = replicationOutbox()->markPending(
        uuid: $mutation->operationUuid,
        sanitizedError: 'standby unavailable',
        availableAt: $availableAt,
    );
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($marked)->toBeTrue()
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->available_at?->equalTo($availableAt))->toBeTrue()
        ->and($operation->last_error)->toBe('standby unavailable')
        ->and(replicationOutbox()->hasUnfinishedWork('documents'))->toBeTrue()
        ->and(replicationOutbox()->hasUnfinishedWork('documents', 7))->toBeTrue()
        ->and(replicationOutbox()->hasUnfinishedWork('documents', 8))->toBeFalse();
});

it('prunes completed tombstones while retaining operations required for current object metadata', function (): void {
    // Arrange
    $completedAt = CarbonImmutable::parse('2026-07-01 10:00:00');
    setStorageTestNow($completedAt);
    $mutation = replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: 'reports/deleted.pdf',
        type: ReplicationOperationType::Delete,
        checksum: null,
        objectMetadata: [],
        at: $completedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    replicationOutbox()->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: $completedAt,
    );
    replicationOutbox()->completeSynchronously($mutation->operationUuid, $completedAt);
    $currentMutation = replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: 'reports/current.pdf',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: ['metadata' => ['customer' => '42']],
        at: $completedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    replicationOutbox()->markAuthoritativeApplied(
        uuid: $currentMutation->operationUuid,
        mapping: replicationMapping(),
        backend: 'documents-primary',
        at: $completedAt,
    );
    replicationOutbox()->completeSynchronously($currentMutation->operationUuid, $completedAt);

    // Act
    $pruned = replicationOutbox()->pruneCompletedBefore($completedAt->addDay(), 10);
    $object = ObjectState::query()->where('path', $mutation->path)->firstOrFail();

    // Assert
    expect($pruned)->toBe(1)
        ->and(ReplicationOperation::query()->find($mutation->operationUuid))->toBeNull()
        ->and($object->generation)->toBe(1)
        ->and($object->latest_operation_uuid)->toBe($mutation->operationUuid)
        ->and($object->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($object->tombstoned_at?->equalTo($completedAt))->toBeTrue()
        ->and(ReplicationOperation::query()->find($currentMutation->operationUuid))->not->toBeNull()
        ->and(replicationOutbox()->declaredObjectMetadata('documents', $currentMutation->path))->toBe([
            'metadata' => ['customer' => '42'],
        ]);
});

it('rejects invalid mutation paths and checksum combinations', function (
    string $path,
    ReplicationOperationType $type,
    ?string $checksum,
): void {
    // Arrange
    $callbackInvoked = false;

    // Act
    $act = fn () => replicationOutbox()->withPreparedMutation(
        mapping: replicationMapping(),
        path: $path,
        type: $type,
        checksum: $checksum,
        objectMetadata: [],
        at: CarbonImmutable::parse('2026-09-10 10:00:00'),
        callback: function () use (&$callbackInvoked): void {
            $callbackInvoked = true;
        },
    );

    // Assert
    expect($act)->toThrow(InvalidArgumentException::class)
        ->and($callbackInvoked)->toBeFalse()
        ->and(ObjectState::query()->count())->toBe(0)
        ->and(ReplicationOperation::query()->count())->toBe(0);
})->with([
    'empty path' => ['', ReplicationOperationType::Copy, str_repeat('a', 64)],
    'path over 1024 bytes' => [str_repeat('x', 1025), ReplicationOperationType::Copy, str_repeat('a', 64)],
    'copy without checksum' => ['file.txt', ReplicationOperationType::Copy, null],
    'copy with uppercase checksum' => ['file.txt', ReplicationOperationType::Copy, str_repeat('A', 64)],
    'copy with short checksum' => ['file.txt', ReplicationOperationType::Copy, str_repeat('a', 63)],
    'delete with checksum' => ['file.txt', ReplicationOperationType::Delete, str_repeat('a', 64)],
]);

it('accepts a path at the 1024-byte boundary', function (): void {
    // Arrange
    $path = str_repeat('x', 1024);

    // Act
    $mutation = prepareCopyMutation($path);

    // Assert
    expect($mutation->path)->toBe($path)
        ->and(ReplicationOperation::query()->where('path', $path)->exists())->toBeTrue();
});

it('rejects timeout settings that let execution outlive its lease or object lock', function (
    int $processTimeout,
    int $lockWait,
    int $leaseTimeout,
    int $lockTtl,
): void {
    // Arrange
    config()->set([
        'resilient-storage.timeouts.process' => $processTimeout,
        'resilient-storage.timeouts.lease' => $leaseTimeout,
        'resilient-storage.locks.wait_seconds' => $lockWait,
        'resilient-storage.locks.ttl_seconds' => $lockTtl,
    ]);

    // Act
    $act = fn () => prepareCopyMutation('reports/unsafe-timeouts.pdf');

    // Assert
    expect($act)->toThrow(
        InvalidArgumentException::class,
        'Storage timeouts must satisfy process timeout + object lock wait < lease timeout < object lock TTL.',
    )->and(ObjectState::query()->count())->toBe(0);
})->with([
    'process and wait equal lease' => [25, 5, 30, 60],
    'lease equals lock TTL' => [20, 5, 30, 30],
]);
