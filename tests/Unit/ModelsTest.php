<?php

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;

it('resolves configured connections and table names', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.database.connection' => 'resilient-test',
        'resilient-storage.database.tables.failover_states' => 'custom_failover_states',
        'resilient-storage.database.tables.object_states' => 'custom_object_states',
        'resilient-storage.database.tables.replication_operations' => 'custom_operations',
    ]);

    // Act
    $models = [
        new FailoverState,
        new ObjectState,
        new ReplicationOperation,
    ];

    // Assert
    expect(array_map(fn ($model): ?string => $model->getConnectionName(), $models))
        ->toBe(['resilient-test', 'resilient-test', 'resilient-test'])
        ->and(array_map(fn ($model): string => $model->getTable(), $models))
        ->toBe(['custom_failover_states', 'custom_object_states', 'custom_operations']);
});

it('casts failover state attributes and applies defaults', function (): void {
    // Arrange
    $model = new FailoverState;

    // Act
    $model->setRawAttributes([
        ...$model->getAttributes(),
        'fallback_ready' => 1,
        'preferred_last_success_at' => '2026-09-10 12:00:00',
    ]);

    // Assert
    expect($model->recovery_phase)->toBe(RecoveryPhase::Idle)
        ->and($model->epoch)->toBe(1)
        ->and($model->fallback_ready)->toBeTrue()
        ->and($model->preferred_last_success_at->format('Y-m-d H:i:s'))->toBe('2026-09-10 12:00:00');
});

it('casts object and operation state attributes', function (): void {
    // Arrange
    $object = new ObjectState;
    $operation = new ReplicationOperation;

    // Act
    $object->setRawAttributes([
        'generation' => 4,
        'desired_state' => DesiredObjectState::Deleted->value,
        'tombstoned_at' => '2026-09-10 12:00:00',
    ]);
    $operation->setRawAttributes([
        ...$operation->getAttributes(),
        'generation' => 4,
        'operation_type' => ReplicationOperationType::Delete->value,
        'object_metadata' => '{"visibility":"private"}',
        'available_at' => '2026-09-10 12:05:00',
    ]);

    // Assert
    expect($object->generation)->toBe(4)
        ->and($object->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($object->tombstoned_at->format('Y-m-d H:i:s'))->toBe('2026-09-10 12:00:00')
        ->and($operation->getKeyName())->toBe('uuid')
        ->and($operation->getKeyType())->toBe('string')
        ->and($operation->getIncrementing())->toBeFalse()
        ->and($operation->status)->toBe(ReplicationStatus::Preparing)
        ->and($operation->operation_type)->toBe(ReplicationOperationType::Delete)
        ->and($operation->object_metadata)->toBe(['visibility' => 'private'])
        ->and($operation->available_at->format('Y-m-d H:i:s'))->toBe('2026-09-10 12:05:00');
});
