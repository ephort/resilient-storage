<?php

use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;

it('creates a mapping with configured policies and resolves its backends', function (): void {
    // Arrange
    $configuration = [
        'driver' => 'resilient',
        'preferred' => 'primary',
        'fallback' => 'secondary',
        'automatic_failover' => true,
        'automatic_failback' => false,
    ];

    // Act
    $mapping = LogicalDiskMapping::fromArray('documents', $configuration);

    // Assert
    expect($mapping->logicalDisk)->toBe('documents')
        ->and($mapping->preferredBackend)->toBe('primary')
        ->and($mapping->fallbackBackend)->toBe('secondary')
        ->and($mapping->automaticFailover)->toBeTrue()
        ->and($mapping->automaticFailback)->toBeFalse()
        ->and($mapping->backend(BackendRole::Preferred))->toBe('primary')
        ->and($mapping->backend(BackendRole::Fallback))->toBe('secondary')
        ->and($mapping->roleOf('primary'))->toBe(BackendRole::Preferred)
        ->and($mapping->roleOf('secondary'))->toBe(BackendRole::Fallback)
        ->and($mapping->oppositeOf('primary'))->toBe('secondary')
        ->and($mapping->oppositeOf('secondary'))->toBe('primary');
});

it('uses global failover policy defaults when disk policies are omitted', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.automatic_failover' => true,
        'resilient-storage.automatic_failback' => true,
    ]);

    // Act
    $mapping = LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'primary',
            'fallback' => 'secondary',
        ],
    );

    // Assert
    expect($mapping->automaticFailover)->toBeTrue()
        ->and($mapping->automaticFailback)->toBeTrue();
});

it('rejects invalid logical disk and backend mappings', function (string $logicalDisk, array $configuration, string $message): void {
    // Arrange
    $createMapping = fn (): LogicalDiskMapping => LogicalDiskMapping::fromArray($logicalDisk, $configuration);

    // Act / Assert
    expect($createMapping)->toThrow(InvalidLogicalDiskMappingException::class, $message);
})->with([
    'empty logical disk' => ['', ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => 'secondary'], 'must use the resilient driver'],
    'logical disk over 255 characters' => [str_repeat('a', 256), ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => 'secondary'], 'must use the resilient driver'],
    'wrong driver' => ['documents', ['driver' => 'local', 'preferred' => 'primary', 'fallback' => 'secondary'], 'must use the resilient driver'],
    'missing preferred backend' => ['documents', ['driver' => 'resilient', 'fallback' => 'secondary'], 'requires preferred and fallback disks'],
    'empty fallback backend' => ['documents', ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => ''], 'requires preferred and fallback disks'],
    'preferred backend over 255 characters' => ['documents', ['driver' => 'resilient', 'preferred' => str_repeat('a', 256), 'fallback' => 'secondary'], 'requires preferred and fallback disks'],
    'identical backends' => ['documents', ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => 'primary'], 'recursive or identical backend mapping'],
    'logical disk as preferred backend' => ['documents', ['driver' => 'resilient', 'preferred' => 'documents', 'fallback' => 'secondary'], 'recursive or identical backend mapping'],
    'logical disk as fallback backend' => ['documents', ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => 'documents'], 'recursive or identical backend mapping'],
]);

it('requires explicit or inherited failover policies to be boolean', function (string $policy, mixed $value): void {
    // Arrange
    $configuration = [
        'driver' => 'resilient',
        'preferred' => 'primary',
        'fallback' => 'secondary',
        $policy => $value,
    ];

    // Act / Assert
    expect(fn (): LogicalDiskMapping => LogicalDiskMapping::fromArray('documents', $configuration))
        ->toThrow(InvalidLogicalDiskMappingException::class, 'requires boolean failover policies');
})->with([
    'string automatic failover' => ['automatic_failover', 'true'],
    'integer automatic failover' => ['automatic_failover', 1],
    'string automatic failback' => ['automatic_failback', 'false'],
    'integer automatic failback' => ['automatic_failback', 0],
]);

it('rejects a backend that does not belong to the mapping', function (): void {
    // Arrange
    $mapping = LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'primary',
            'fallback' => 'secondary',
        ],
    );

    // Act / Assert
    expect(fn (): BackendRole => $mapping->roleOf('archive'))
        ->toThrow(InvalidLogicalDiskMappingException::class, 'Backend [archive] does not belong to [documents].');
});

it('creates a configured mapping only when both backends are physical disks', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'driver' => 'resilient',
            'preferred' => 'primary',
            'fallback' => 'secondary',
        ],
        'filesystems.disks.primary' => ['driver' => 'local', 'root' => '/tmp/primary'],
        'filesystems.disks.secondary' => ['driver' => 's3', 'bucket' => 'secondary'],
    ]);

    // Act
    $mapping = LogicalDiskMapping::fromConfig('documents');

    // Assert
    expect($mapping->logicalDisk)->toBe('documents')
        ->and($mapping->preferredBackend)->toBe('primary')
        ->and($mapping->fallbackBackend)->toBe('secondary');
});

it('rejects an unconfigured logical disk', function (): void {
    // Arrange
    config()->set('filesystems.disks.documents', null);

    // Act / Assert
    expect(fn (): LogicalDiskMapping => LogicalDiskMapping::fromConfig('documents'))
        ->toThrow(InvalidLogicalDiskMappingException::class, 'Logical disk [documents] is not configured.');
});

it('rejects backends that are not configured physical disks', function (string $backend, mixed $backendConfiguration): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'driver' => 'resilient',
            'preferred' => 'primary',
            'fallback' => 'secondary',
        ],
        'filesystems.disks.primary' => ['driver' => 'local'],
        'filesystems.disks.secondary' => ['driver' => 's3'],
        "filesystems.disks.{$backend}" => $backendConfiguration,
    ]);

    // Act / Assert
    expect(fn (): LogicalDiskMapping => LogicalDiskMapping::fromConfig('documents'))
        ->toThrow(InvalidLogicalDiskMappingException::class, "Backend [{$backend}] for [documents] must be a configured physical disk.");
})->with([
    'missing preferred backend' => ['primary', null],
    'missing fallback backend' => ['secondary', null],
    'resilient preferred backend' => ['primary', ['driver' => 'resilient']],
    'resilient fallback backend' => ['secondary', ['driver' => 'resilient']],
    'preferred backend without a driver' => ['primary', []],
    'fallback backend without a driver' => ['secondary', []],
]);
