<?php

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
        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
                $table->string('fallback_backend')->nullable()->after('preferred_backend');
                $table->timestamp('recovery_started_at')->nullable()->after('recovery_phase');
            });

        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table): void {
                $table->unsignedBigInteger('state_epoch')->default(1)->after('generation');
                $table->index(['logical_disk', 'state_epoch', 'status'], 'rs_ro_disk_epoch_status_ix');
            });
    }

    public function down(): void
    {
        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table): void {
                $table->dropIndex('rs_ro_disk_epoch_status_ix');
                $table->dropColumn('state_epoch');
            });

        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
                $table->dropColumn(['fallback_backend', 'recovery_started_at']);
            });
    }
};
