<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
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

it('prunes only completed operations older than the retention cutoff', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 14:00:00');
    setStorageTestNow($now);
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    $old = createCompletedPruneOperation($outbox, $mapping, 'current.txt', $now->subDays(31));
    $recent = createCompletedPruneOperation($outbox, $mapping, 'current.txt', $now->subDays(29));
    $pending = createPendingPruneOperation($outbox, $mapping, 'pending.txt', $now->subDays(40));

    // Act
    $this->artisan('resilient-storage:prune', ['--days' => 30])
        ->expectsOutputToContain('Pruned 1 completed replication operation(s).')
        ->assertSuccessful();

    // Assert
    expect(ReplicationOperation::query()->find($old->operationUuid))->toBeNull()
        ->and(ReplicationOperation::query()->find($recent->operationUuid)?->status)->toBe(ReplicationStatus::Completed)
        ->and(ReplicationOperation::query()->find($pending->operationUuid)?->status)->toBe(ReplicationStatus::Pending);
});

function createCompletedPruneOperation(
    ReplicationOutbox $outbox,
    LogicalDiskMapping $mapping,
    string $path,
    CarbonImmutable $at,
): StorageMutation {
    $mutation = createPendingPruneOperation($outbox, $mapping, $path, $at);
    ReplicationOperation::query()->whereKey($mutation->operationUuid)->update([
        'status' => ReplicationStatus::Completed,
        'target_applied_at' => $at,
        'completed_at' => $at,
    ]);

    return $mutation;
}

function createPendingPruneOperation(
    ReplicationOutbox $outbox,
    LogicalDiskMapping $mapping,
    string $path,
    CarbonImmutable $at,
): StorageMutation {
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: $path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('b', 64),
        objectMetadata: [],
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied($mutation->operationUuid, $mapping, 'documents-primary', $at);
    $outbox->markPending($mutation->operationUuid, null, $at);

    return $mutation;
}
