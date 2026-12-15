<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Ephort\ResilientStorage\Support\WorkerConfiguration;
use Illuminate\Console\Command;
use Throwable;

final class WorkCommand extends Command
{
    protected $signature = 'resilient-storage:work {--role=replication : replication or health} {--once : Process at most one job} {--stop-when-empty : Exit when the queue is empty}';

    protected $description = 'Run a Laravel queue worker with the storage queue and timeout budget';

    public function handle(WorkerConfiguration $workers): int
    {
        try {
            $role = $this->option('role');
            $settings = $workers->forRole(is_string($role) ? $role : '');
            $connection = config("queue.connections.{$settings['connection']}");

            if (! is_array($connection) || ($connection['driver'] ?? null) !== 'redis'
                || ! is_int($connection['retry_after'] ?? null)
                || $connection['retry_after'] <= $settings['timeout']) {
                $this->components->error('Storage workers require a Redis queue connection with retry_after above the worker timeout.');

                return self::FAILURE;
            }
        } catch (Throwable) {
            $this->components->error('Invalid storage worker configuration. Check role, queue, timeout, and attempts.');

            return self::FAILURE;
        }

        return $this->call('queue:work', [
            'connection' => $settings['connection'],
            '--queue' => $settings['queue'],
            '--timeout' => $settings['timeout'],
            '--tries' => $settings['tries'],
            '--once' => (bool) $this->option('once'),
            '--stop-when-empty' => (bool) $this->option('stop-when-empty'),
        ]);
    }
}
