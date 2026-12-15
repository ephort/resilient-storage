<?php

use Ephort\ResilientStorage\Models\FailoverState;

beforeEach(function (): void {
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local'],
        'documents-fallback' => ['driver' => 'local'],
    ]);
});

it('initializes durable state for configured resilient disks', function (): void {
    // Arrange
    $this->migratePackageDatabase();

    // Act
    $this->artisan('resilient-storage:initialize')
        ->expectsOutputToContain('Initialized [documents].')
        ->assertSuccessful();

    // Assert
    $state = FailoverState::query()->where('logical_disk', 'documents')->firstOrFail();

    expect($state->preferred_backend)->toBe('documents-primary')
        ->and($state->fallback_backend)->toBe('documents-fallback')
        ->and($state->active_backend)->toBe('documents-primary')
        ->and($state->fallback_ready)->toBeFalse();
});

it('fails when there are no resilient disks to initialize', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'local' => ['driver' => 'local'],
    ]);

    // Act & Assert
    $this->artisan('resilient-storage:initialize')
        ->expectsOutputToContain('No resilient storage disks are configured.')
        ->assertFailed();
});
