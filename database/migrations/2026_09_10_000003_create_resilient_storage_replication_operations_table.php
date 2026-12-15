<?php

use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function getConnection(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function up(): void
    {
        $objectStatesTable = config('resilient-storage.database.tables.object_states');

        Schema::connection($this->getConnection())
            ->create(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table) use ($objectStatesTable): void {
                $table->innoDb();
                $table->uuid('uuid')->primary();
                $table->unsignedBigInteger('storage_object_state_id');
                $table->string('logical_disk');
                $table->string('path', 1024);
                $table->char('path_hash', 64);
                $table->unsignedBigInteger('generation');
                $table->string('operation_type');
                $table->string('authoritative_backend')->nullable();
                $table->string('source_backend')->nullable();
                $table->string('target_backend');
                $table->string('status')->default(ReplicationStatus::Preparing->value);
                $table->char('checksum', 64)->nullable();
                $table->json('object_metadata')->nullable();
                $table->timestamp('source_applied_at')->nullable();
                $table->timestamp('target_applied_at')->nullable();
                $table->unsignedInteger('attempts')->default(0);
                $table->timestamp('available_at')->nullable();
                $table->uuid('lease_token')->nullable();
                $table->timestamp('lease_expires_at')->nullable();
                $table->timestamp('processing_started_at')->nullable();
                $table->text('last_error')->nullable();
                $table->timestamp('completed_at')->nullable();
                $table->timestamps();

                $table->foreign('storage_object_state_id', 'rs_ro_object_fk')
                    ->references('id')
                    ->on($objectStatesTable)
                    ->restrictOnDelete();
                $table->unique(['storage_object_state_id', 'generation'], 'rs_ro_object_gen_uq');
                $table->index(['logical_disk', 'path_hash'], 'rs_ro_disk_hash_ix');
                $table->index(['status', 'available_at'], 'rs_ro_status_available_ix');
                $table->index(['target_backend', 'status', 'available_at'], 'rs_ro_target_status_ix');
                $table->index(['source_backend', 'target_backend', 'status'], 'rs_ro_source_target_ix');
                $table->index('lease_expires_at', 'rs_ro_lease_expiry_ix');
                $table->index('completed_at', 'rs_ro_completed_ix');
            });
    }

    public function down(): void
    {
        Schema::connection($this->getConnection())
            ->dropIfExists(config('resilient-storage.database.tables.replication_operations'));
    }
};
