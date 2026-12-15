<?php

use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Illuminate\Support\Facades\Bus;

it('dispatches a health monitor job for each selected logical disk', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'avatars' => [
            'driver' => 'resilient',
            'preferred' => 'avatars-primary',
            'fallback' => 'avatars-fallback',
        ],
        'documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    ]);
    Bus::fake();

    // Act
    $this->artisan('resilient-storage:monitor', ['--disk' => ['documents']])
        ->expectsOutputToContain('Dispatched 1 storage health job(s).')
        ->assertSuccessful();

    // Assert
    Bus::assertDispatched(
        MonitorStorageHealth::class,
        fn (MonitorStorageHealth $job): bool => $job->logicalDisk === 'documents',
    );
    Bus::assertNotDispatched(
        MonitorStorageHealth::class,
        fn (MonitorStorageHealth $job): bool => $job->logicalDisk === 'avatars',
    );
});
