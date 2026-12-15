<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Support\StorageSweep;
use Illuminate\Console\Command;

final class SweepCommand extends Command
{
    protected $signature = 'resilient-storage:sweep {--limit= : Maximum candidates of each type}';

    protected $description = 'Redispatch durable storage work missed by the queue';

    public function handle(StorageSweep $sweep): int
    {
        $configured = max(1, (int) config('resilient-storage.queue.sweep_batch_size', 100));
        $option = $this->option('limit');
        $limit = is_numeric($option) ? max(1, (int) $option) : $configured;
        $result = $sweep->run(CarbonImmutable::now(), $limit);

        $this->table(
            ['Replication jobs', 'Stale operations', 'Abandoned operations', 'Recovery jobs'],
            [[
                $result->replicationJobsDispatched,
                $result->staleOperationsSuperseded,
                $result->abandonedOperationsCancelled,
                $result->recoveryJobsDispatched,
            ]],
        );

        return self::SUCCESS;
    }
}
