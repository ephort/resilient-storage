<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    /** @var list<string> */
    private array $nullableFailoverTimestamps = [
        'recovery_started_at',
        'preferred_last_success_at',
        'preferred_last_failure_at',
        'preferred_circuit_open_until',
        'fallback_last_success_at',
        'fallback_last_failure_at',
        'fallback_circuit_open_until',
        'last_verified_at',
    ];

    /** @var list<string> */
    private array $nullableOperationTimestamps = [
        'source_applied_at',
        'target_applied_at',
        'available_at',
        'lease_expires_at',
        'processing_started_at',
        'completed_at',
    ];

    public function getConnection(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function up(): void
    {
        $this->changePrecision(6);
    }

    public function down(): void
    {
        $this->changePrecision(0);
    }

    private function changePrecision(int $precision): void
    {
        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table) use ($precision): void {
                foreach ($this->nullableFailoverTimestamps as $column) {
                    $table->timestamp($column, $precision)->nullable()->change();
                }

                $table->timestamp('created_at', $precision)->nullable()->change();
                $table->timestamp('updated_at', $precision)->nullable()->change();
            });

        Schema::connection($this->getConnection())
            ->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table) use ($precision): void {
                foreach ($this->nullableOperationTimestamps as $column) {
                    $table->timestamp($column, $precision)->nullable()->change();
                }

                $table->timestamp('created_at', $precision)->nullable()->change();
                $table->timestamp('updated_at', $precision)->nullable()->change();
            });
    }
};
