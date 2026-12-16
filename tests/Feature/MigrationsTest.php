<?php

use Illuminate\Database\QueryException;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->artisan('migrate:fresh')->assertSuccessful();
    // Start these explicit migration tests before the package's automatic migrations.
    $this->artisan('migrate:reset')->assertSuccessful();
});

function migrateResilientStorage(): void
{
    test()->artisan('migrate', [
        '--path' => dirname(__DIR__, 2).'/database/migrations',
        '--realpath' => true,
    ])->assertSuccessful();
}

it('runs and rolls back all package migrations', function (): void {
    // Arrange
    $tables = array_values(config('resilient-storage.database.tables'));

    // Act
    migrateResilientStorage();

    // Assert
    foreach ($tables as $table) {
        expect(Schema::hasTable($table))->toBeTrue();
    }

    // Act
    $this->artisan('migrate:rollback', [
        '--path' => dirname(__DIR__, 2).'/database/migrations',
        '--realpath' => true,
    ])->assertSuccessful();

    // Assert
    foreach ($tables as $table) {
        expect(Schema::hasTable($table))->toBeFalse();
    }
});

it('creates no package rows during application boot or migration', function (): void {
    // Arrange
    migrateResilientStorage();

    // Act
    $rowCounts = collect(config('resilient-storage.database.tables'))
        ->mapWithKeys(fn (string $table, string $name): array => [$name => DB::table($table)->count()]);

    // Assert
    expect($rowCounts->all())->toBe([
        'failover_states' => 0,
        'object_states' => 0,
        'replication_operations' => 0,
        'adoptions' => 0,
        'adoption_items' => 0,
    ]);
});

it('creates the claim and recovery indexes with explicit short names', function (): void {
    // Arrange
    migrateResilientStorage();
    $operationsTable = config('resilient-storage.database.tables.replication_operations');

    // Act
    $indexNames = collect(Schema::getIndexes($operationsTable))->pluck('name');

    // Assert
    expect($indexNames)->toContain(
        'rs_ro_object_gen_uq',
        'rs_ro_disk_hash_ix',
        'rs_ro_status_available_ix',
        'rs_ro_target_status_ix',
        'rs_ro_source_target_ix',
        'rs_ro_lease_expiry_ix',
        'rs_ro_completed_ix',
        'rs_ro_disk_epoch_status_ix',
    );
});

it('uses InnoDB for every consistency table', function (): void {
    // Arrange
    migrateResilientStorage();
    $tables = array_values(config('resilient-storage.database.tables'));

    // Act
    $engines = collect(Schema::getTables())
        ->whereIn('name', $tables)
        ->pluck('engine', 'name');

    // Assert
    expect($engines)->toHaveCount(count($tables));

    foreach ($tables as $table) {
        expect(strtolower($engines[$table]))->toBe('innodb');
    }
})->skip(fn (): bool => DB::getDriverName() !== 'mysql', 'MySQL-specific storage engine assertion.');

it('creates every documented schema column', function (): void {
    // Arrange
    migrateResilientStorage();
    $tables = config('resilient-storage.database.tables');

    // Act
    $hasFailoverColumns = Schema::hasColumns($tables['failover_states'], [
        'id', 'logical_disk', 'preferred_backend', 'fallback_backend', 'active_backend', 'recovery_phase',
        'recovery_started_at', 'epoch', 'adoption_uuid', 'adopted_namespace', 'recovery_checkpoint',
        'fallback_ready', 'preferred_last_success_at', 'preferred_last_failure_at',
        'preferred_consecutive_successes', 'preferred_consecutive_failures', 'preferred_circuit_open_until',
        'fallback_last_success_at', 'fallback_last_failure_at', 'fallback_consecutive_successes',
        'fallback_consecutive_failures', 'fallback_circuit_open_until', 'last_verified_epoch',
        'last_verified_at', 'created_at', 'updated_at',
    ]);
    $hasObjectColumns = Schema::hasColumns($tables['object_states'], [
        'id', 'logical_disk', 'path', 'path_hash', 'generation', 'desired_state', 'checksum',
        'latest_operation_uuid', 'tombstoned_at', 'created_at', 'updated_at',
    ]);
    $hasOperationColumns = Schema::hasColumns($tables['replication_operations'], [
        'uuid', 'storage_object_state_id', 'logical_disk', 'path', 'path_hash', 'generation', 'state_epoch',
        'operation_type', 'authoritative_backend', 'source_backend', 'target_backend', 'status',
        'checksum', 'object_metadata', 'source_applied_at', 'target_applied_at', 'attempts',
        'available_at', 'lease_token', 'lease_expires_at', 'processing_started_at', 'last_error',
        'completed_at', 'created_at', 'updated_at',
    ]);

    // Assert
    expect($hasFailoverColumns)->toBeTrue()
        ->and($hasObjectColumns)->toBeTrue()
        ->and($hasOperationColumns)->toBeTrue();
});

it('enforces logical disk uniqueness', function (): void {
    // Arrange
    migrateResilientStorage();
    $table = config('resilient-storage.database.tables.failover_states');
    $state = [
        'logical_disk' => 'documents',
        'preferred_backend' => 'primary-documents',
        'active_backend' => 'primary-documents',
    ];
    DB::table($table)->insert($state);

    // Act and Assert
    expect(fn () => DB::table($table)->insert($state))->toThrow(QueryException::class);
});

it('enforces object identity and generation uniqueness', function (): void {
    // Arrange
    migrateResilientStorage();
    $objectTable = config('resilient-storage.database.tables.object_states');
    $operationTable = config('resilient-storage.database.tables.replication_operations');
    $path = 'documents/report.pdf';
    $pathHash = hash('sha256', $path);
    $object = [
        'logical_disk' => 'documents',
        'path' => $path,
        'path_hash' => $pathHash,
        'desired_state' => 'present',
    ];
    $objectId = DB::table($objectTable)->insertGetId($object);
    $operation = [
        'uuid' => (string) Str::uuid(),
        'storage_object_state_id' => $objectId,
        'logical_disk' => 'documents',
        'path' => $path,
        'path_hash' => $pathHash,
        'generation' => 1,
        'operation_type' => 'copy',
        'target_backend' => 'fallback-documents',
    ];
    DB::table($operationTable)->insert($operation);

    // Act and Assert
    expect(fn () => DB::table($objectTable)->insert($object))->toThrow(QueryException::class)
        ->and(fn () => DB::table($operationTable)->insert([
            ...$operation,
            'uuid' => (string) Str::uuid(),
        ]))->toThrow(QueryException::class);
});

it('uses the configured connection and table names', function (): void {
    // Arrange
    config()->set('database.connections.resilient-test', config('database.connections.testing'));
    config()->set([
        'resilient-storage.database.connection' => 'resilient-test',
        'resilient-storage.database.tables.failover_states' => 'custom_failover_states',
        'resilient-storage.database.tables.object_states' => 'custom_object_states',
        'resilient-storage.database.tables.replication_operations' => 'custom_replication_operations',
        'resilient-storage.database.tables.adoptions' => 'custom_adoptions',
        'resilient-storage.database.tables.adoption_items' => 'custom_adoption_items',
    ]);

    // Act
    migrateResilientStorage();

    // Assert
    expect(Schema::connection('resilient-test')->hasTable('custom_failover_states'))->toBeTrue()
        ->and(Schema::connection('resilient-test')->hasTable('custom_object_states'))->toBeTrue()
        ->and(Schema::connection('resilient-test')->hasTable('custom_replication_operations'))->toBeTrue()
        ->and(Schema::connection('resilient-test')->hasTable('custom_adoptions'))->toBeTrue()
        ->and(Schema::connection('resilient-test')->hasTable('custom_adoption_items'))->toBeTrue();
});

it('respects pretend mode on the configured connection', function (): void {
    // Arrange
    config()->set('database.connections.resilient-test', config('database.connections.testing'));
    config()->set([
        'resilient-storage.database.connection' => 'resilient-test',
        'resilient-storage.database.tables.failover_states' => 'pretend_failover_states',
        'resilient-storage.database.tables.object_states' => 'pretend_object_states',
        'resilient-storage.database.tables.replication_operations' => 'pretend_replication_operations',
    ]);

    // Act
    $this->artisan('migrate', [
        '--path' => dirname(__DIR__, 2).'/database/migrations',
        '--realpath' => true,
        '--pretend' => true,
    ])->assertSuccessful();

    // Assert
    expect(Schema::connection('resilient-test')->hasTable('pretend_failover_states'))->toBeFalse()
        ->and(Schema::connection('resilient-test')->hasTable('pretend_object_states'))->toBeFalse()
        ->and(Schema::connection('resilient-test')->hasTable('pretend_replication_operations'))->toBeFalse();
});
