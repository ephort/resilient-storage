<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\DB;

return new class extends Migration
{
    public function getConnection(): ?string
    {
        return config('resilient-storage.database.connection') ?: null;
    }

    public function up(): void
    {
        $connection = DB::connection($this->getConnection());
        $table = config('resilient-storage.database.tables.replication_operations');
        $connection->getSchemaBuilder()->table($table, function (Blueprint $table): void {
            $table->unsignedInteger('execution_failures')->default(0);
            $table->dateTime('dispatch_until', 6)->nullable();
            $table->index(['logical_disk', 'status', 'dispatch_until'], 'rs_ro_dispatch_ix');
        });

        // Old rows cannot distinguish outage attempts. Preserve their budget conservatively.
        $connection->table($table)->whereIn('status', ['pending', 'processing'])
            ->where('attempts', '>', 0)->update(['execution_failures' => DB::raw('attempts')]);

        $connection->getSchemaBuilder()->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
            $table->dateTime('last_dispatch_at', 6)->nullable();
            $table->unsignedBigInteger('last_pending_count')->default(0);
        });
    }

    public function down(): void
    {
        $schema = DB::connection($this->getConnection())->getSchemaBuilder();
        $schema->table(config('resilient-storage.database.tables.failover_states'), function (Blueprint $table): void {
            $table->dropColumn(['last_dispatch_at', 'last_pending_count']);
        });
        $schema->table(config('resilient-storage.database.tables.replication_operations'), function (Blueprint $table): void {
            $table->dropIndex('rs_ro_dispatch_ix');
            $table->dropColumn(['execution_failures', 'dispatch_until']);
        });
    }
};
