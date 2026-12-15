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
                foreach (['preferred', 'fallback'] as $role) {
                    $table->boolean("{$role}_suspended")->default(false);
                    $table->timestamp("{$role}_suspended_at", 6)->nullable();
                    $table->timestamp("{$role}_last_outage_at", 6)->nullable();
                    $table->timestamp("{$role}_probe_started_at", 6)->nullable();
                    $table->boolean("{$role}_probing")->default(false);
                    $table->timestamp("{$role}_last_probe_at", 6)->nullable();
                    $table->timestamp("{$role}_stable_since", 6)->nullable();
                    $table->unsignedInteger("{$role}_probe_successes")->default(0);
                    $table->unsignedInteger("{$role}_transfer_throttles")->default(0);
                    $table->unsignedTinyInteger("{$role}_catch_up_limit")->nullable();
                    $table->unsignedTinyInteger("{$role}_batch_successes")->default(0);
                    $table->timestamp("{$role}_batch_completed_at", 6)->nullable();
                }
            });
    }

    public function down(): void
    {
        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
                foreach (['preferred', 'fallback'] as $role) {
                    $table->dropColumn([
                        "{$role}_suspended", "{$role}_suspended_at", "{$role}_last_outage_at", "{$role}_probe_started_at",
                        "{$role}_probing", "{$role}_last_probe_at", "{$role}_stable_since", "{$role}_transfer_throttles",
                        "{$role}_probe_successes", "{$role}_catch_up_limit", "{$role}_batch_successes", "{$role}_batch_completed_at",
                    ]);
                }
            });
    }
};
