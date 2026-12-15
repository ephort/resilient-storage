<?php

namespace Ephort\ResilientStorage\Support;

use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Contracts\Config\Repository;

final readonly class RuntimeBootstrap
{
    public function __construct(private Repository $config, private WorkerConfiguration $workers) {}

    public function registerQueue(): void
    {
        // The application owns its configuration, including an explicit override.
        if ($this->config->has('queue.connections.resilient-storage')) {
            return;
        }

        $this->config->set('queue.connections.resilient-storage', [
            'driver' => 'redis',
            'connection' => 'default',
            'queue' => $this->config->get('resilient-storage.queue.name'),
            'retry_after' => $this->workers->retryAfter(),
            'block_for' => 1,
            'after_commit' => false,
        ]);
    }

    public function registerSchedule(Schedule $schedule): void
    {
        if ($this->config->get('resilient-storage.maintenance.enabled') !== true) {
            return;
        }

        $schedule->command('resilient-storage:monitor')->everyMinute()->withoutOverlapping()->onOneServer();
        $schedule->command('resilient-storage:sweep')->everyMinute()->withoutOverlapping()->onOneServer();
        $schedule->command('resilient-storage:prune')->daily()->withoutOverlapping()->onOneServer();
        $schedule->command('resilient-storage:prune-temp')->hourly()->withoutOverlapping()->onOneServer();
    }
}
