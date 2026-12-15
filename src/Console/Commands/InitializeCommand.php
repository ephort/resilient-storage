<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\ConfiguredLogicalDisks;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Illuminate\Console\Command;
use Throwable;

final class InitializeCommand extends Command
{
    protected $signature = 'resilient-storage:initialize {--disk=* : Logical disks to initialize}';

    protected $description = 'Initialize durable state for configured resilient storage disks';

    public function handle(ConfiguredLogicalDisks $disks, StorageStateManager $states): int
    {
        $logicalDisks = $this->selectedDisks($disks);

        if ($logicalDisks === []) {
            $this->components->warn('No resilient storage disks are configured.');

            return self::FAILURE;
        }

        try {
            foreach ($logicalDisks as $logicalDisk) {
                $states->initialize(LogicalDiskMapping::fromConfig($logicalDisk));
                $this->components->info("Initialized [{$logicalDisk}].");
            }
        } catch (Throwable $failure) {
            $this->components->error($failure->getMessage());

            return self::FAILURE;
        }

        return self::SUCCESS;
    }

    /** @return list<string> */
    private function selectedDisks(ConfiguredLogicalDisks $disks): array
    {
        $selected = $this->option('disk');

        return is_array($selected) && $selected !== []
            ? array_values(array_filter($selected, 'is_string'))
            : $disks->all();
    }
}
