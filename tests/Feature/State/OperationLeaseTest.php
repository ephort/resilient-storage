<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\OperationLease;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Database\DatabaseManager;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.ttl_seconds' => 90,
        'resilient-storage.timeouts.process' => 20,
        'resilient-storage.timeouts.lease' => 30,
        'resilient-storage.timeouts.preparing_grace' => 60,
    ]);

    $this->migratePackageDatabase();

    FailoverState::query()->create([
        'logical_disk' => 'documents',
        'preferred_backend' => 'documents-primary',
        'fallback_backend' => 'documents-fallback',
        'active_backend' => 'documents-primary',
        'epoch' => 3,
    ]);
});

function leaseOutbox(): ReplicationOutbox
{
    return app(ReplicationOutbox::class);
}

function leaseMapping(): LogicalDiskMapping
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

function preparePendingOperation(
    string $path = 'leases/pending.txt',
    ?CarbonImmutable $availableAt = null,
): StorageMutation {
    $preparedAt = CarbonImmutable::parse('2026-09-10 09:00:00');
    $mutation = leaseOutbox()->withPreparedMutation(
        mapping: leaseMapping(),
        path: $path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('d', 64),
        objectMetadata: [],
        at: $preparedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    leaseOutbox()->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: leaseMapping(),
        backend: 'documents-primary',
        at: $preparedAt,
    );
    leaseOutbox()->markPending(
        uuid: $mutation->operationUuid,
        sanitizedError: null,
        availableAt: $availableAt ?? $preparedAt,
    );

    return $mutation;
}

it('claims pending work only when available including the exact boundary', function (): void {
    // Arrange
    $availableAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    $mutation = preparePendingOperation(availableAt: $availableAt);

    // Act
    $earlyLease = leaseOutbox()->claim($mutation->operationUuid, $availableAt->subSecond());
    $boundaryLease = leaseOutbox()->claim($mutation->operationUuid, $availableAt);
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($earlyLease)->toBeNull()
        ->and($boundaryLease)->toBeInstanceOf(OperationLease::class)
        ->and($boundaryLease->generation)->toBe(1)
        ->and($boundaryLease->attempt)->toBe(1)
        ->and($boundaryLease->expiresAt->equalTo($availableAt->addSeconds(30)))->toBeTrue()
        ->and($operation->status)->toBe(ReplicationStatus::Processing)
        ->and($operation->attempts)->toBe(1)
        ->and($operation->lease_token)->toBe($boundaryLease->token);
});

it('does not steal an unexpired lease and reclaims it at the exact expiry boundary', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    $mutation = preparePendingOperation();
    $firstLease = leaseOutbox()->claim($mutation->operationUuid, $claimedAt);

    // Act
    $beforeExpiry = leaseOutbox()->claim($mutation->operationUuid, $firstLease->expiresAt->subSecond());
    $replacement = leaseOutbox()->claim($mutation->operationUuid, $firstLease->expiresAt);

    // Assert
    expect($beforeExpiry)->toBeNull()
        ->and($replacement)->toBeInstanceOf(OperationLease::class)
        ->and($replacement->token)->not->toBe($firstLease->token)
        ->and($replacement->attempt)->toBe(2)
        ->and($replacement->expiresAt->equalTo($firstLease->expiresAt->addSeconds(30)))->toBeTrue();
});

it('applies work outside a database transaction and completes while the lease is valid', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    setStorageTestNow($claimedAt->addSeconds(10));
    $mutation = preparePendingOperation();
    $lease = leaseOutbox()->claim($mutation->operationUuid, $claimedAt);
    $callbackTransactionLevel = null;

    // Act
    $result = leaseOutbox()->applyAndComplete(
        lease: $lease,
        callback: function (ReplicationOperation $operation) use (&$callbackTransactionLevel): string {
            $callbackTransactionLevel = app(DatabaseManager::class)->connection()->transactionLevel();

            expect($operation->status)->toBe(ReplicationStatus::Processing);

            return 'replicated';
        },
    );
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($result)->toBe('replicated')
        ->and($callbackTransactionLevel)->toBe(0)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->target_applied_at?->equalTo(CarbonImmutable::now()))->toBeTrue()
        ->and($operation->completed_at?->equalTo(CarbonImmutable::now()))->toBeTrue()
        ->and($operation->lease_token)->toBeNull()
        ->and($operation->lease_expires_at)->toBeNull()
        ->and($operation->processing_started_at)->toBeNull()
        ->and(leaseOutbox()->hasUnfinishedWork('documents'))->toBeFalse();
});

it('releases retries as backlog-visible pending work until their next claim time', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    $availableAt = $claimedAt->addMinute();
    $mutation = preparePendingOperation();
    $lease = leaseOutbox()->claim($mutation->operationUuid, $claimedAt);

    // Act
    leaseOutbox()->releaseForRetry(
        lease: $lease,
        sanitizedError: 'connection timed out',
        at: $claimedAt->addSecond(),
        availableAt: $availableAt,
    );
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);
    $tooEarly = leaseOutbox()->claim($mutation->operationUuid, $availableAt->subSecond());
    $nextLease = leaseOutbox()->claim($mutation->operationUuid, $availableAt);

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->last_error)->toBe('connection timed out')
        ->and($operation->available_at?->equalTo($availableAt))->toBeTrue()
        ->and($operation->lease_token)->toBeNull()
        ->and(leaseOutbox()->hasUnfinishedWork('documents'))->toBeTrue()
        ->and($tooEarly)->toBeNull()
        ->and($nextLease)->toBeInstanceOf(OperationLease::class)
        ->and($nextLease->attempt)->toBe(2);
});

it('rejects a stale lease after the operation has been reclaimed', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    setStorageTestNow($claimedAt->addSeconds(31));
    $mutation = preparePendingOperation();
    $staleLease = leaseOutbox()->claim($mutation->operationUuid, $claimedAt);
    $currentLease = leaseOutbox()->claim($mutation->operationUuid, $staleLease->expiresAt);
    $callbackInvoked = false;

    // Act
    $act = fn () => leaseOutbox()->applyAndComplete(
        lease: $staleLease,
        callback: function () use (&$callbackInvoked): void {
            $callbackInvoked = true;
        },
    );

    // Assert
    expect($act)->toThrow(OperationLeaseLostException::class)
        ->and($callbackInvoked)->toBeFalse()
        ->and(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->lease_token)
        ->toBe($currentLease->token);
});

it('supersedes a claimed operation when a newer generation owns the object', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    $first = preparePendingOperation('leases/versioned.txt');
    leaseOutbox()->claim($first->operationUuid, $claimedAt);
    $second = leaseOutbox()->withPreparedMutation(
        mapping: leaseMapping(),
        path: $first->path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('e', 64),
        objectMetadata: [],
        at: $claimedAt->addSecond(),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );

    // Act
    $superseded = leaseOutbox()->supersedeIfStale($first->operationUuid);
    $oldOperation = ReplicationOperation::query()->findOrFail($first->operationUuid);

    // Assert
    expect($second->generation)->toBe(2)
        ->and($superseded)->toBeTrue()
        ->and($oldOperation->status)->toBe(ReplicationStatus::Superseded)
        ->and($oldOperation->lease_token)->toBeNull()
        ->and($oldOperation->lease_expires_at)->toBeNull()
        ->and(leaseOutbox()->claim($first->operationUuid, $claimedAt->addMinutes(2)))->toBeNull();
});

it('durably supersedes a stale generation rejected during apply', function (): void {
    // Arrange
    $claimedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    setStorageTestNow($claimedAt->addSeconds(2));
    $first = preparePendingOperation('leases/stale-apply.txt');
    $lease = leaseOutbox()->claim($first->operationUuid, $claimedAt);
    leaseOutbox()->withPreparedMutation(
        mapping: leaseMapping(),
        path: $first->path,
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('e', 64),
        objectMetadata: [],
        at: $claimedAt->addSecond(),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $callbackInvoked = false;

    // Act
    $act = fn () => leaseOutbox()->applyAndComplete(
        lease: $lease,
        callback: function () use (&$callbackInvoked): void {
            $callbackInvoked = true;
        },
    );

    // Assert
    expect($act)->toThrow(OperationLeaseLostException::class)
        ->and($callbackInvoked)->toBeFalse()
        ->and(ReplicationOperation::query()->findOrFail($first->operationUuid)->status)
        ->toBe(ReplicationStatus::Superseded);
});

it('cancels abandoned preparing work only after grace with backend absence proof', function (): void {
    // Arrange
    $preparedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    setStorageTestNow($preparedAt);
    $mutation = leaseOutbox()->withPreparedMutation(
        mapping: leaseMapping(),
        path: 'leases/abandoned.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('f', 64),
        objectMetadata: [],
        at: $preparedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );

    // Act
    $beforeGrace = leaseOutbox()->cancelAbandonedPreparing(
        uuid: $mutation->operationUuid,
        reason: 'not found on either backend',
        at: $preparedAt->addSeconds(59),
        backendAbsenceVerified: true,
    );
    $withoutProof = leaseOutbox()->cancelAbandonedPreparing(
        uuid: $mutation->operationUuid,
        reason: 'not found on either backend',
        at: $preparedAt->addSeconds(60),
        backendAbsenceVerified: false,
    );
    $atBoundaryWithProof = leaseOutbox()->cancelAbandonedPreparing(
        uuid: $mutation->operationUuid,
        reason: 'not found on either backend',
        at: $preparedAt->addSeconds(60),
        backendAbsenceVerified: true,
    );
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($beforeGrace)->toBeFalse()
        ->and($withoutProof)->toBeFalse()
        ->and($atBoundaryWithProof)->toBeTrue()
        ->and($operation->status)->toBe(ReplicationStatus::Cancelled)
        ->and($operation->last_error)->toBe('not found on either backend')
        ->and($operation->completed_at?->equalTo($preparedAt->addSeconds(60)))->toBeTrue()
        ->and(leaseOutbox()->hasUnfinishedWork('documents'))->toBeFalse();
});
