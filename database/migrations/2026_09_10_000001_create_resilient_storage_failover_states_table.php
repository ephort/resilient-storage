<?php

use Ephort\ResilientStorage\Enums\RecoveryPhase;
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
            ->create(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
                $table->innoDb();
                $table->id();
                $table->string('logical_disk');
                $table->string('preferred_backend');
                $table->string('active_backend');
                $table->string('recovery_phase')->default(RecoveryPhase::Idle->value);
                $table->unsignedBigInteger('epoch')->default(1);
                $table->boolean('fallback_ready')->default(false);
                $table->timestamp('preferred_last_success_at')->nullable();
                $table->timestamp('preferred_last_failure_at')->nullable();
                $table->unsignedInteger('preferred_consecutive_successes')->default(0);
                $table->unsignedInteger('preferred_consecutive_failures')->default(0);
                $table->timestamp('preferred_circuit_open_until')->nullable();
                $table->timestamp('fallback_last_success_at')->nullable();
                $table->timestamp('fallback_last_failure_at')->nullable();
                $table->unsignedInteger('fallback_consecutive_successes')->default(0);
                $table->unsignedInteger('fallback_consecutive_failures')->default(0);
                $table->timestamp('fallback_circuit_open_until')->nullable();
                $table->unsignedBigInteger('last_verified_epoch')->nullable();
                $table->timestamp('last_verified_at')->nullable();
                $table->timestamps();

                $table->unique('logical_disk', 'rs_fs_logical_uq');
            });
    }

    public function down(): void
    {
        Schema::connection($this->getConnection())
            ->dropIfExists(config('resilient-storage.database.tables.failover_states'));
    }
};
