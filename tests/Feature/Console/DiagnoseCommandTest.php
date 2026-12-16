<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Database\DatabaseManager;
use Illuminate\Database\QueryException;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Process;
use Mockery\MockInterface;

it('passes baseline diagnostics for initialized mappings and valid replaceable bindings', function (bool $skipProbe): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'name' => 'documents',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => [
            'driver' => 'local',
            'root' => storage_path('framework/testing/disks/primary'),
            'throw' => true,
            'resilient_timeout_enforced' => true,
            'resilient_timeout_seconds' => 1,
        ],
        'documents-fallback' => [
            'driver' => 'local',
            'root' => storage_path('framework/testing/disks/fallback'),
            'throw' => true,
            'resilient_timeout_enforced' => true,
            'resilient_timeout_seconds' => 1,
        ],
    ]);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.locks.store', 'shared-database');
    config()->set('resilient-storage.locks.shared', true);
    config()->set('cache.stores.shared-database', [
        'driver' => 'database',
        'connection' => 'shared-locks',
        'table' => 'cache',
        'lock_table' => 'cache_locks',
    ]);
    config()->set('database.connections.shared-locks', ['driver' => 'mysql']);
    $this->migratePackageDatabase();
    app(StorageStateManager::class)->initialize(LogicalDiskMapping::fromConfig('documents'));
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    /** @var StorageHealthProbe&MockInterface $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->times($skipProbe ? 0 : 2)->andReturn(HealthProbeResult::healthy());
    app()->instance(StorageHealthProbe::class, $probe);
    /** @var FilesystemManager&MockInterface $filesystems */
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('disk')->once()->with('documents');
    app()->instance(FilesystemManager::class, $filesystems);

    // Act & Assert
    $this->artisan('resilient-storage:diagnose', ['--no-probe' => $skipProbe])
        ->expectsOutputToContain('health.recovery_threshold=5')
        ->expectsOutputToContain('health.minimum_stable_seconds=300')
        ->expectsOutputToContain('health.failback_stable_seconds=900')
        ->expectsOutputToContain('health.max_probe_gap_seconds=120')
        ->expectsOutputToContain('health.catch_up_concurrency=8')
        ->expectsOutputToContain('Resilient-storage diagnostics passed.')
        ->assertSuccessful();
})->with([false, true]);

it('explains invalid recovery policy before probing', function (): void {
    // Arrange
    config()->set('resilient-storage.health.catch_up_concurrency', 9);

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('health.catch_up_concurrency must be an integer between 1 and 8')
        ->assertFailed();
});

it('reports pending age, role suspension and stale monitoring under the effective policy', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'name' => 'documents', 'preferred' => 'primary', 'fallback' => 'fallback'],
        'primary' => ['driver' => 'local'],
        'fallback' => ['driver' => 'local'],
    ]);
    config()->set('resilient-storage.health.max_probe_gap_seconds', 10);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    setStorageTestNow('2026-10-10 10:00:00');
    $now = CarbonImmutable::now();
    $mapping = LogicalDiskMapping::fromConfig('documents');
    app(StorageStateManager::class)->initialize($mapping);
    $outbox = app(ReplicationOutbox::class);
    $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'private-path',
        type: ReplicationOperationType::Delete,
        checksum: null,
        objectMetadata: [],
        at: $now,
        callback: function (StorageMutation $mutation) use ($mapping, $outbox, $now): void {
            $outbox->markAuthoritativeApplied(uuid: $mutation->operationUuid, mapping: $mapping, backend: 'primary', at: $now);
            $outbox->markPending(uuid: $mutation->operationUuid, sanitizedError: null, availableAt: $now);
        },
    );
    setStorageTestNow($now->addMinute());
    FailoverState::sole()->update(['recovery_checkpoint' => [
        'epoch' => 1, 'primary' => 'private-path', 'fallback' => 'private-path', 'count' => 23, 'complete' => false,
    ]]);
    FailoverState::query()->where('logical_disk', 'documents')->update([
        'preferred_last_probe_at' => $now->addSeconds(50),
        'fallback_last_probe_at' => $now->addSeconds(49),
        'fallback_suspended' => true,
    ]);

    // Act & Assert: the local lock store fails the production prerequisite.
    $this->artisan('resilient-storage:diagnose', ['--no-probe' => true])
        ->expectsOutputToContain('health.max_probe_gap_seconds=10')
        ->expectsOutputToContain('Backlog [documents]: pending=1, oldest pending age=60s')
        ->expectsOutputToContain('Failback verification [documents]: checked=23')
        ->expectsOutputToContain('[documents:fallback] suspended=yes')
        ->expectsOutputToContain('Stale monitoring [documents:fallback]')
        ->doesntExpectOutputToContain('Stale monitoring [documents:preferred]')
        ->doesntExpectOutputToContain('private-path')
        ->assertFailed();
});

it('explains the migration stage without querying missing state tables', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'name' => 'documents', 'preferred' => 'primary', 'fallback' => 'fallback'],
        'primary' => ['driver' => 'local'],
        'fallback' => ['driver' => 'local'],
    ]);
    config()->set('resilient-storage.database.tables.failover_states', 'missing_installation_state');
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose', ['--no-probe' => true])
        ->expectsOutputToContain('Package schema is missing. Run php artisan resilient-storage:install, review the migrations, then run php artisan migrate.')
        ->assertFailed();
});

it('explains the initialization stage without creating durable state', function (): void {
    // Arrange
    $this->migratePackageDatabase();
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'name' => 'documents', 'preferred' => 'primary', 'fallback' => 'fallback'],
        'primary' => ['driver' => 'local'],
        'fallback' => ['driver' => 'local'],
    ]);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));

    // Act
    $this->artisan('resilient-storage:diagnose', ['--no-probe' => true])
        ->expectsOutputToContain('resilient-storage:initialize --disk=documents')
        ->assertFailed();

    // Assert
    expect(FailoverState::query()->count())->toBe(0);
});

it('reports a database connection failure without exposing database credentials', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'name' => 'documents', 'preferred' => 'primary', 'fallback' => 'fallback'],
        'primary' => ['driver' => 'local'],
        'fallback' => ['driver' => 'local'],
    ]);
    $database = Mockery::mock(DatabaseManager::class);
    $database->shouldReceive('connection')->once()->andThrow(new QueryException(
        'testing', 'select ?', ['database-secret'], new RuntimeException('database-secret'),
    ));
    app()->instance(DatabaseManager::class, $database);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose', ['--no-probe' => true])
        ->expectsOutputToContain('Database check failed. Check the configured MySQL connection')
        ->doesntExpectOutputToContain('database-secret')
        ->assertFailed();
});

it('fails when fallback readiness has no recorded verification', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'name' => 'documents',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local'],
        'documents-fallback' => ['driver' => 'local'],
    ]);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    $this->migratePackageDatabase();
    app(StorageStateManager::class)->initialize(LogicalDiskMapping::fromConfig('documents'));
    FailoverState::query()->where('logical_disk', 'documents')->update(['fallback_ready' => true]);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('has no recorded verification')
        ->assertFailed();
});

it('redacts configured credentials from diagnostic failures', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local', 'secret' => 'diagnostic-secret'],
        'documents-fallback' => ['driver' => 'local'],
    ]);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    app()->bind(ReplicationExecutor::class, fn () => throw new RuntimeException('failed with diagnostic-secret'));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('failed with [redacted]')
        ->doesntExpectOutputToContain('diagnostic-secret')
        ->assertFailed();
});

it('reports physical disks that do not throw backend exceptions', function (): void {
    // Arrange
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'name' => 'documents',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local', 'throw' => false],
        'documents-fallback' => ['driver' => 'local', 'throw' => true],
    ]);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    $this->migratePackageDatabase();
    app(StorageStateManager::class)->initialize(LogicalDiskMapping::fromConfig('documents'));
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    /** @var StorageHealthProbe&MockInterface $probe */
    $probe = Mockery::mock(StorageHealthProbe::class);
    $probe->shouldReceive('probe')->twice()->andReturn(HealthProbeResult::healthy());
    app()->instance(StorageHealthProbe::class, $probe);

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('must set [throw] to true')
        ->assertFailed();
});

it('reports an unavailable default rclone executable', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    Process::fake(fn () => Process::result(exitCode: 127));
    Process::preventStrayProcesses();

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('requires a working rclone executable')
        ->assertFailed();
});

it('reports an unsupported rclone version', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    Process::fake(fn () => Process::result(output: "rclone v1.69.0\n"));
    Process::preventStrayProcesses();

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('requires rclone 1.70.0 or newer')
        ->assertFailed();
});

it('reports an unusable spool directory', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir().'/missing-resilient-spool');
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('spool directory must exist and be writable')
        ->assertFailed();
});

it('reports invalid timeout ordering', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.timeouts.job', 305);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('process timeout + lock wait < job and lease timeouts')
        ->assertFailed();
});

it('reports a health-job timeout that cannot cover two serial process windows', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.timeouts.health_job', 600);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('two process timeouts < health-job timeout')
        ->assertFailed();
});

it('reports a lock store that is not verifiably shared', function (array $configuration, bool $shared): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.locks.store', 'unsafe');
    config()->set('resilient-storage.locks.shared', $shared);
    config()->set('cache.stores.unsafe', $configuration);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('lock store must use a supported shared driver and be explicitly declared shared')
        ->assertFailed();
})->with([
    'array driver' => [['driver' => 'array'], true],
    'file driver' => [['driver' => 'file'], true],
    'null driver' => [['driver' => 'null'], true],
    'custom driver' => [['driver' => 'custom'], true],
    'undeclared Redis driver' => [['driver' => 'redis'], false],
]);

it('reports a database lock store backed by SQLite', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.locks.store', 'unsafe-database');
    config()->set('resilient-storage.locks.shared', true);
    config()->set('cache.stores.unsafe-database', [
        'driver' => 'database',
        'connection' => 'unsafe-sqlite',
    ]);
    config()->set('database.connections.unsafe-sqlite', [
        'driver' => 'sqlite',
        'database' => ':memory:',
    ]);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('database lock store must use a shared MySQL connection')
        ->assertFailed();
});

it('reports a Redis retry interval that does not exceed its job timeout', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.queue.connection', 'storage-redis');
    config()->set('queue.connections.storage-redis', [
        'driver' => 'redis',
        'retry_after' => 330,
    ]);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('retry_after must exceed its 330-second job timeout')
        ->assertFailed();
});

it('applies the health timeout to its inherited Redis connection', function (): void {
    // Arrange
    config()->set('filesystems.disks', []);
    config()->set('resilient-storage.spool.path', sys_get_temp_dir());
    config()->set('resilient-storage.spool.max_object_size', 1024);
    config()->set('resilient-storage.queue.connection', 'storage-redis');
    config()->set('queue.connections.storage-redis', [
        'driver' => 'redis',
        'retry_after' => 331,
    ]);
    app()->instance(ReplicationExecutor::class, Mockery::mock(ReplicationExecutor::class));
    app()->instance(StorageHealthProbe::class, Mockery::mock(StorageHealthProbe::class));

    // Act & Assert
    $this->artisan('resilient-storage:diagnose')
        ->expectsOutputToContain('health Redis queue [storage-redis] retry_after must exceed its 1020-second job timeout')
        ->assertFailed();
});
