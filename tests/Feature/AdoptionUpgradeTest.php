<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;

it('continues managed history without adoption when upgrading migration 7 with cached 1.0 tables', function (): void {
    $tables = [
        'failover_states' => 'legacy_disks',
        'object_states' => 'legacy_objects',
        'replication_operations' => 'legacy_operations',
    ];
    config()->set([
        'database.default' => 'upgrade',
        'database.connections.upgrade' => ['driver' => 'sqlite', 'database' => ':memory:'],
        'resilient-storage.database.connection' => 'upgrade',
        'resilient-storage.database.tables' => $tables,
        'resilient-storage.locks.store' => 'array',
    ]);

    $directory = dirname(__DIR__, 2).'/database/migrations';
    foreach (glob($directory.'/*_00000[1-7]_*.php') as $file) {
        (require $file)->up();
    }

    $at = CarbonImmutable::now();
    $uuid = (string) Str::uuid();
    $path = 'reports/annual.txt';
    $history = [
        'logical_disk' => 'documents',
        'path' => $path,
        'path_hash' => hash('sha256', $path),
        'generation' => 3,
        'checksum' => hash('sha256', 'original'),
    ];
    DB::table($tables['failover_states'])->insert([
        'logical_disk' => 'documents',
        'preferred_backend' => 'primary',
        'fallback_backend' => 'standby',
        'active_backend' => 'primary',
        'epoch' => 5,
    ]);
    $id = DB::table($tables['object_states'])->insertGetId($history + [
        'desired_state' => 'present',
        'latest_operation_uuid' => $uuid,
    ]);
    DB::table($tables['replication_operations'])->insert($history + [
        'uuid' => $uuid,
        'storage_object_state_id' => $id,
        'state_epoch' => 5,
        'operation_type' => 'copy',
        'authoritative_backend' => 'primary',
        'source_backend' => 'primary',
        'target_backend' => 'standby',
        'status' => 'completed',
        'source_applied_at' => $at,
        'target_applied_at' => $at,
        'completed_at' => $at,
    ]);

    (require $directory.'/2026_12_16_000008_add_resilient_storage_adoptions.php')->up();

    $mapping = LogicalDiskMapping::fromArray('documents', [
        'driver' => 'resilient',
        'preferred' => 'primary',
        'fallback' => 'standby',
    ]);
    $outbox = app(ReplicationOutbox::class);
    expect($outbox->isCurrent($uuid))->toBeTrue()
        ->and($outbox->isReadableFrom('documents', $path, 'standby'))->toBeTrue();

    $replacement = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: $path,
        type: ReplicationOperationType::Copy,
        checksum: hash('sha256', 'replacement'),
        objectMetadata: [],
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    expect($replacement->generation)->toBe(4)
        ->and($replacement->stateEpoch)->toBe(5)
        ->and($outbox->markAuthoritativeApplied($replacement->operationUuid, $mapping, 'primary', $at))->toBeTrue()
        ->and($outbox->completeSynchronously($replacement->operationUuid, $at))->toBeTrue()
        ->and($outbox->isReadableFrom('documents', $path, 'standby'))->toBeTrue();

    $this->assertDatabaseHas($tables['failover_states'], [
        'logical_disk' => 'documents',
        'adoption_uuid' => null,
        'adopted_namespace' => null,
    ]);
    $this->assertDatabaseHas($tables['replication_operations'], ['uuid' => $uuid, 'status' => 'completed']);
    expect(DB::table($tables['replication_operations'])->whereNotNull('adoption_uuid')->exists())->toBeFalse();
    $this->assertDatabaseCount('resilient_storage_adoptions', 0);
    $this->assertDatabaseCount('resilient_storage_adoption_items', 0);
});
