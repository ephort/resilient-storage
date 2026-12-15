<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Illuminate\Console\Command;

final class PruneCommand extends Command
{
    protected $signature = 'resilient-storage:prune {--days= : Completed-operation retention in days} {--limit= : Maximum rows to prune}';

    protected $description = 'Prune old completed replication-operation history';

    public function handle(ReplicationOutbox $outbox): int
    {
        $days = is_numeric($this->option('days'))
            ? max(1, (int) $this->option('days'))
            : max(1, (int) config('resilient-storage.retention.completed_days', 30));
        $limit = is_numeric($this->option('limit'))
            ? max(1, (int) $this->option('limit'))
            : max(1, (int) config('resilient-storage.retention.prune_batch_size', 500));
        $pruned = $outbox->pruneCompletedBefore(CarbonImmutable::now()->subDays($days), $limit);

        $this->components->info("Pruned {$pruned} completed replication operation(s).");

        return self::SUCCESS;
    }
}
