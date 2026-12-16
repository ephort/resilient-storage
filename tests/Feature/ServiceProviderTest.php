<?php

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\ResilientStorageServiceProvider;
use Ephort\ResilientStorage\State\StorageStateManager;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\ServiceProvider;

final class TestReplicationExecutor implements ReplicationExecutor
{
    public function inspectObjectIdentity(string $disk, string $path): ObjectIdentityResult
    {
        return ObjectIdentityResult::absent();
    }

    public function copyObject(string $sourceDisk, string $targetDisk, string $path, ReplicationIdentity $expectedIdentity): ReplicationResult
    {
        return ReplicationResult::success('copied');
    }

    public function deleteObject(string $targetDisk, string $path, int $expectedGeneration): ReplicationResult
    {
        return ReplicationResult::success('deleted');
    }

    public function verifyOneWay(string $sourceDisk, string $targetDisk, ReplicationScope $scope): ReplicationResult
    {
        return ReplicationResult::success('verified');
    }
}

final class TestStorageHealthProbe implements StorageHealthProbe
{
    public function probe(string $physicalDisk): HealthProbeResult
    {
        return HealthProbeResult::healthy();
    }
}

it('registers the package service provider', function (): void {
    expect($this->app->getProvider(ResilientStorageServiceProvider::class))
        ->toBeInstanceOf(ResilientStorageServiceProvider::class);
});

it('preserves nested defaults when registering partial consumer configuration', function (): void {
    // Arrange
    config()->set('resilient-storage', [
        'database' => [
            'connection' => 'consumer-storage',
        ],
    ]);

    // Act
    (new ResilientStorageServiceProvider($this->app))->register();

    // Assert
    expect(config('resilient-storage.database.connection'))->toBe('consumer-storage')
        ->and(config('resilient-storage.database.tables'))->toBe([
            'failover_states' => 'resilient_storage_failover_states',
            'object_states' => 'resilient_storage_object_states',
            'replication_operations' => 'resilient_storage_replication_operations',
            'adoptions' => 'resilient_storage_adoptions',
            'adoption_items' => 'resilient_storage_adoption_items',
        ])->and(config('resilient-storage.queue.name'))->toBe('storage-replication');
});

it('fills missing recovery settings while respecting partial health overrides', function (bool $cached): void {
    // Arrange
    $this->app->instance('config_loaded_from_cache', $cached);
    config()->set('resilient-storage.health', [
        'recovery_threshold' => 3,
        'minimum_stable_seconds' => 1,
        'max_probe_gap_seconds' => 2,
    ]);

    // Act
    (new ResilientStorageServiceProvider($this->app))->register();

    // Assert
    expect(app(StorageStateManager::class))->toBeInstanceOf(StorageStateManager::class)
        ->and(config('resilient-storage.health.recovery_threshold'))->toBe(3)
        ->and(config('resilient-storage.health.minimum_stable_seconds'))->toBe(1)
        ->and(config('resilient-storage.health.max_probe_gap_seconds'))->toBe(2)
        ->and(config('resilient-storage.health.failback_stable_seconds'))->toBe(900)
        ->and(config('resilient-storage.health.catch_up_concurrency'))->toBe(8);
})->with([false, true]);

it('publishes configuration with the documented tag', function (): void {
    $paths = ServiceProvider::pathsToPublish(
        ResilientStorageServiceProvider::class,
        'resilient-storage-config',
    );

    expect($paths)->toBe([
        dirname(__DIR__, 2).'/config/resilient-storage.php' => config_path('resilient-storage.php'),
    ]);
});

it('publishes migrations with the documented tag', function (): void {
    // Arrange
    $source = dirname(__DIR__, 2).'/database/migrations';

    // Act
    $paths = ServiceProvider::pathsToPublish(
        ResilientStorageServiceProvider::class,
        'resilient-storage-migrations',
    );

    // Assert
    expect($paths)->toBe([
        $source => database_path('migrations'),
    ]);
});

it('repeatedly publishes, runs, and rolls back canonical migrations', function (): void {
    // Arrange
    $sourceFiles = glob(dirname(__DIR__, 2).'/database/migrations/*.php');
    $publishedFiles = array_map(
        fn (string $file): string => database_path('migrations/'.basename($file)),
        $sourceFiles,
    );
    $tables = array_values(config('resilient-storage.database.tables'));
    $existingMigrations = glob(database_path('migrations/*.php'));

    // Act
    try {
        $this->artisan('migrate:fresh')->assertSuccessful();

        $this->artisan('vendor:publish', [
            '--tag' => 'resilient-storage-migrations',
            '--force' => true,
        ])->assertSuccessful();

        $firstPublication = array_values(array_diff(glob(database_path('migrations/*.php')), $existingMigrations));

        $this->artisan('migrate', [
            '--path' => database_path('migrations'),
            '--realpath' => true,
        ])->assertSuccessful();

        $createdTables = array_map(fn (string $table): bool => Schema::hasTable($table), $tables);

        $this->artisan('migrate:rollback', [
            '--path' => database_path('migrations'),
            '--realpath' => true,
        ])->assertSuccessful();

        $rolledBackTables = array_map(fn (string $table): bool => Schema::hasTable($table), $tables);

        $this->artisan('vendor:publish', [
            '--tag' => 'resilient-storage-migrations',
            '--force' => true,
        ])->assertSuccessful();

        $secondPublication = array_values(array_diff(glob(database_path('migrations/*.php')), $existingMigrations));
    } finally {
        foreach ($publishedFiles as $publishedFile) {
            if (is_file($publishedFile)) {
                unlink($publishedFile);
            }
        }
    }

    // Assert
    expect($sourceFiles)->toHaveCount(8)
        ->and($firstPublication)->toBe($publishedFiles)
        ->and($createdTables)->toBe(array_fill(0, count($tables), true))
        ->and($rolledBackTables)->toBe(array_fill(0, count($tables), false))
        ->and($secondPublication)->toBe($publishedFiles);
});

it('declares Laravel package discovery metadata', function (): void {
    $composer = json_decode(
        file_get_contents(dirname(__DIR__, 2).'/composer.json'),
        true,
        flags: JSON_THROW_ON_ERROR,
    );

    expect($composer['extra']['laravel']['providers'] ?? [])->toBe([
        ResilientStorageServiceProvider::class,
    ]);
});

it('registers package metadata with the about command', function (): void {
    $this->artisan('about', ['--only' => 'Ephort Resilient Storage'])
        ->expectsOutputToContain('resilient-storage.php')
        ->assertSuccessful();
});

it('registers all package commands', function (): void {
    // Act
    $exitCode = Artisan::call('list', ['--raw' => true]);

    // Assert
    expect($exitCode)->toBe(0)
        ->and(Artisan::output())->toContain(
            'resilient-storage:install',
            'resilient-storage:initialize',
            'resilient-storage:monitor',
            'resilient-storage:sweep',
            'resilient-storage:verify',
            'resilient-storage:prune',
            'resilient-storage:prune-temp',
            'resilient-storage:diagnose',
            'resilient-storage:work',
        );
});

it('resolves configured replacements for the executor and health probe contracts', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.executor' => TestReplicationExecutor::class,
        'resilient-storage.health.probe' => TestStorageHealthProbe::class,
    ]);

    // Act
    $executor = app(ReplicationExecutor::class);
    $probe = app(StorageHealthProbe::class);

    // Assert
    expect($executor)->toBeInstanceOf(TestReplicationExecutor::class)
        ->and($probe)->toBeInstanceOf(TestStorageHealthProbe::class);
});
