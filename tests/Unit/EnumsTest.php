<?php

use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;

it('defines the durable schema vocabulary', function (): void {
    // Arrange
    $enumClasses = [
        BackendRole::class,
        RecoveryPhase::class,
        DesiredObjectState::class,
        ReplicationOperationType::class,
        ReplicationStatus::class,
    ];

    // Act
    $values = collect($enumClasses)
        ->mapWithKeys(fn (string $enum): array => [$enum => array_column($enum::cases(), 'value')]);

    // Assert
    expect($values->all())->toBe([
        BackendRole::class => ['preferred', 'fallback'],
        RecoveryPhase::class => ['idle', 'recovering', 'verifying', 'switching', 'blocked'],
        DesiredObjectState::class => ['present', 'deleted'],
        ReplicationOperationType::class => ['copy', 'delete'],
        ReplicationStatus::class => ['preparing', 'pending', 'processing', 'completed', 'failed', 'superseded', 'cancelled'],
    ]);
});
