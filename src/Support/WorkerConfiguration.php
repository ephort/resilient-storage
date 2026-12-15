<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;

final class WorkerConfiguration
{
    /** @return array{connection: string, queue: string, timeout: int, tries: int} */
    public function forRole(string $role): array
    {
        if (! in_array($role, ['replication', 'health'], true)) {
            throw new InvalidStorageConfigurationException('Worker role must be replication or health.');
        }

        $health = $role === 'health';
        $connection = config('resilient-storage.queue.connection') ?: config('queue.default');
        if ($health) {
            $connection = config('resilient-storage.queue.health_connection') ?: $connection;
        }
        $queue = config($health ? 'resilient-storage.queue.health_name' : 'resilient-storage.queue.name');
        $jobTimeout = config($health ? 'resilient-storage.timeouts.health_job' : 'resilient-storage.timeouts.job');
        $tries = config('resilient-storage.queue.max_attempts');

        if (! is_string($connection) || $connection === ''
            || ! is_string($queue) || $queue === '' || str_contains($queue, ',')
            || ! is_int($jobTimeout) || $jobTimeout <= 0 || $jobTimeout > PHP_INT_MAX - 180
            || ! is_int($tries) || $tries <= 0) {
            throw new InvalidStorageConfigurationException('Storage workers require a connection, one queue name, and positive integer job timeout and attempts.');
        }

        return ['connection' => $connection, 'queue' => $queue, 'timeout' => $jobTimeout + 10, 'tries' => $tries];
    }

    public function retryAfter(): int
    {
        return max($this->forRole('replication')['timeout'], $this->forRole('health')['timeout']) + 170;
    }
}
