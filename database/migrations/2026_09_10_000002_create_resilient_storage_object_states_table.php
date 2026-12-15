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
            ->create(config('resilient-storage.database.tables.object_states'), function (Blueprint $table): void {
                $table->innoDb();
                $table->id();
                $table->string('logical_disk');
                $table->string('path', 1024);
                $table->char('path_hash', 64);
                $table->unsignedBigInteger('generation')->default(0);
                $table->string('desired_state');
                $table->char('checksum', 64)->nullable();
                $table->uuid('latest_operation_uuid')->nullable();
                $table->timestamp('tombstoned_at')->nullable();
                $table->timestamps();

                $table->unique(['logical_disk', 'path_hash'], 'rs_os_disk_hash_uq');
            });
    }

    public function down(): void
    {
        Schema::connection($this->getConnection())
            ->dropIfExists(config('resilient-storage.database.tables.object_states'));
    }
};
