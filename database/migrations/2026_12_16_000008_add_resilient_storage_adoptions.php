<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\DB;

return new class extends Migration
{
    public function getConnection(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function up(): void
    {
        $schema = DB::connection($this->getConnection())->getSchemaBuilder();
        $adoptions = config('resilient-storage.database.tables.adoptions', 'resilient_storage_adoptions');
        $items = config('resilient-storage.database.tables.adoption_items', 'resilient_storage_adoption_items');

        $schema->create($adoptions, function (Blueprint $table): void {
            $table->innoDb();
            $table->uuid('uuid')->primary();
            $table->string('logical_disk');
            $table->string('status');
            $table->unsignedBigInteger('epoch');
            $table->unsignedBigInteger('revision')->default(0);
            $table->char('fingerprint', 64);
            $table->text('cursor')->nullable();
            $table->boolean('discovery_complete')->default(false);
            $table->unsignedBigInteger('discovered_count')->default(0);
            $table->unsignedBigInteger('discovered_bytes')->default(0);
            $table->unsignedBigInteger('completed_count')->default(0);
            $table->unsignedBigInteger('completed_bytes')->default(0);
            $table->timestamp('verification_started_at', 6)->nullable();
            $table->boolean('waiting_for_probe')->default(false);
            $table->text('source_cursor')->nullable();
            $table->text('target_cursor')->nullable();
            $table->unsignedBigInteger('verified_count')->default(0);
            $table->unsignedBigInteger('verified_bytes')->default(0);
            $table->string('blocked_reason')->nullable();
            $table->timestamps(6);

            $table->index('logical_disk', 'rs_a_disk_ix');
        });

        $schema->create($items, function (Blueprint $table) use ($adoptions): void {
            $table->innoDb();
            $table->id();
            $table->uuid('adoption_uuid');
            $table->string('path', 1024);
            $table->char('path_hash', 64);
            $table->unsignedBigInteger('size');
            $table->text('etag');
            $table->text('target_etag')->nullable();
            $table->char('checksum', 64)->nullable();
            $table->char('attributes_hash', 64)->nullable();
            $table->string('status')->default('pending');
            $table->uuid('operation_uuid')->nullable();
            $table->unique('operation_uuid', 'rs_ai_operation_uq');
            $table->uuid('lease_token')->nullable();
            $table->timestamp('lease_expires_at', 6)->nullable();
            $table->timestamps(6);

            $table->foreign('adoption_uuid', 'rs_ai_adoption_fk')
                ->references('uuid')
                ->on($adoptions)
                ->cascadeOnDelete();
            $table->unique(['adoption_uuid', 'path_hash'], 'rs_ai_adoption_hash_uq');
            $table->index(['adoption_uuid', 'status', 'id'], 'rs_ai_admission_ix');
        });

        $schema->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
            $table->uuid('adoption_uuid')->nullable();
            $table->char('adopted_namespace', 64)->nullable();
            $table->json('recovery_checkpoint')->nullable();
        });
        $schema->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table): void {
            $table->uuid('adoption_uuid')->nullable();
        });
    }

    public function down(): void
    {
        $connection = DB::connection($this->getConnection());
        $states = config('resilient-storage.database.tables.failover_states');

        if ($connection->table($states)->useWritePdo()->whereNotNull('adoption_uuid')->orWhereNotNull('adopted_namespace')->exists()) {
            throw new RuntimeException('Cannot roll back while a disk is adopting or relies on adopted storage history.');
        }

        $schema = $connection->getSchemaBuilder();
        $schema->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table): void {
            $table->dropColumn('adoption_uuid');
        });
        $schema->table($states, function (Blueprint $table): void {
            $table->dropColumn(['adoption_uuid', 'adopted_namespace', 'recovery_checkpoint']);
        });
        $schema->dropIfExists(config('resilient-storage.database.tables.adoption_items', 'resilient_storage_adoption_items'));
        $schema->dropIfExists(config('resilient-storage.database.tables.adoptions', 'resilient_storage_adoptions'));
    }
};
