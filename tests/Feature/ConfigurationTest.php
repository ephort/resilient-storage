<?php

use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\State\StorageStateManager;

it('provides complete typed defaults', function (): void {
    // Arrange
    $configuration = config('resilient-storage');

    // Act
    $configuredSections = array_keys($configuration);

    // Assert
    expect($configuredSections)->toBe([
        'database',
        'locks',
        'queue',
        'maintenance',
        'standby',
        'timeouts',
        'health',
        'adoption',
        'visibility',
        'spool',
        'retry_backoff',
        'retention',
        'executor',
        'automatic_failover',
        'automatic_failback',
    ])->and(config('resilient-storage.adoption.backends'))->toBe([])
        ->and(config('resilient-storage.database.tables'))->toBe([
            'failover_states' => 'resilient_storage_failover_states',
            'object_states' => 'resilient_storage_object_states',
            'replication_operations' => 'resilient_storage_replication_operations',
            'adoptions' => 'resilient_storage_adoptions',
            'adoption_items' => 'resilient_storage_adoption_items',
        ])->and(config('resilient-storage.locks'))->toBe([
            'store' => null,
            'shared' => false,
            'prefix' => 'resilient-storage',
            'wait_seconds' => 5,
            'ttl_seconds' => 420,
        ])->and(config('resilient-storage.queue.name'))->toBe('storage-replication')
        ->and(config('resilient-storage.standby'))->toBe([
            'enabled' => true,
            'timeout' => 5,
        ])->and(config('resilient-storage.queue.health_connection'))->toBeNull()
        ->and(config('resilient-storage.queue.health_name'))->toBe('storage-health')
        ->and(config('resilient-storage.timeouts'))->toBe([
            'connection' => 5,
            'operation' => 30,
            'process' => 300,
            'process_idle' => 30,
            'job' => 330,
            'health_job' => 1020,
            'lease' => 390,
            'preparing_grace' => 600,
        ])->and(config('resilient-storage.health'))->toBe([
            'failure_threshold' => 1,
            'throttle_failure_threshold' => 3,
            'recovery_threshold' => 5,
            'minimum_stable_seconds' => 300,
            'failback_stable_seconds' => 900,
            'max_probe_gap_seconds' => 120,
            'catch_up_concurrency' => 8,
            'circuit_cooldown' => 60,
            'probe' => null,
            'probe_prefix' => '.resilient-storage/probes',
        ])->and(config('resilient-storage.visibility'))->toBe([
            'backends' => [],
        ])->and(config('resilient-storage.spool.max_object_size'))->toBe(100 * 1024 * 1024)
        ->and(config('resilient-storage.retry_backoff'))->toBe([10, 30, 60, 300, 900])
        ->and(config('resilient-storage.automatic_failover'))->toBeFalse()
        ->and(config('resilient-storage.automatic_failback'))->toBeFalse();
});

it('rejects invalid recovery settings before resolving storage state', function (string $key, mixed $value): void {
    // Arrange
    config()->set("resilient-storage.health.{$key}", $value);

    // Act & Assert
    expect(fn () => app(StorageStateManager::class))
        ->toThrow(InvalidStorageConfigurationException::class, "resilient-storage.health.{$key}");
})->with([
    ['recovery_threshold', 0],
    ['recovery_threshold', '5'],
    ['minimum_stable_seconds', -1],
    ['failback_stable_seconds', false],
    ['max_probe_gap_seconds', null],
    ['max_probe_gap_seconds', PHP_INT_MAX],
    ['catch_up_concurrency', 0],
    ['catch_up_concurrency', 9],
]);

it('can cache published package configuration', function (): void {
    // Arrange
    $cachePath = $this->app->getCachedConfigPath();
    $publishedConfigPath = config_path('resilient-storage.php');
    $configuration = config()->all();

    // Act
    try {
        $this->artisan('vendor:publish', [
            '--tag' => 'resilient-storage-config',
            '--force' => true,
        ])->assertSuccessful();
        $this->artisan('config:cache')->assertSuccessful();
        $cachedConfiguration = require $cachePath;
    } finally {
        config()->set($configuration);

        if (is_file($cachePath)) {
            unlink($cachePath);
        }

        if (is_file($publishedConfigPath)) {
            unlink($publishedConfigPath);
        }
    }

    // Assert
    expect($cachedConfiguration['resilient-storage']['database']['tables'] ?? null)->toBe([
        'failover_states' => 'resilient_storage_failover_states',
        'object_states' => 'resilient_storage_object_states',
        'replication_operations' => 'resilient_storage_replication_operations',
        'adoptions' => 'resilient_storage_adoptions',
        'adoption_items' => 'resilient_storage_adoption_items',
    ])->and($cachedConfiguration['resilient-storage']['queue']['name'] ?? null)->toBe('storage-replication')
        ->and($cachedConfiguration['resilient-storage']['health']['minimum_stable_seconds'] ?? null)->toBe(300)
        ->and(is_file($cachePath))->toBeFalse();
});
