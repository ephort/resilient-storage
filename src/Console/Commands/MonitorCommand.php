<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Ephort\ResilientStorage\Support\ConfiguredLogicalDisks;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Console\Command;

final class MonitorCommand extends Command
{
    protected $signature = 'resilient-storage:monitor {--disk=* : Logical disks to monitor}';

    protected $description = 'Dispatch storage capability health probes';

    public function handle(ConfiguredLogicalDisks $disks, StorageJobDispatcher $jobs): int
    {
        $selected = $this->option('disk');
        $logicalDisks = is_array($selected) && $selected !== []
            ? array_values(array_filter($selected, 'is_string'))
            : $disks->all();
        $dispatched = 0;

        foreach ($logicalDisks as $logicalDisk) {
            $dispatched += (int) $jobs->dispatchHealthMonitor($logicalDisk);
        }

        $this->components->info("Dispatched {$dispatched} storage health job(s).");

        return $dispatched === count($logicalDisks) ? self::SUCCESS : self::FAILURE;
    }
}
