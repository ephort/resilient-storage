<?php

namespace Ephort\ResilientStorage\Support;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\State\ReplicationAdmission;
use Illuminate\Bus\Dispatcher as LaravelDispatcher;
use Illuminate\Cache\RedisLock;
use Illuminate\Contracts\Bus\Dispatcher;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Queue\RedisQueue;
use Throwable;

final readonly class StorageJobDispatcher
{
    public function __construct(private Dispatcher $dispatcher, private QueueFactory $queues) {}

    public function dispatchReplication(string $operationUuid): bool
    {
        try {
            $job = new ReplicateStorageOperation($operationUuid);
            // Only Laravel's bus is known to deliver through this queue factory.
            $queue = $this->dispatcher instanceof LaravelDispatcher
                ? $this->queues->connection($job->connection) : null;
            if (! $queue instanceof RedisQueue) {
                return ReplicationAdmission::reserve($operationUuid, CarbonImmutable::now()) && $this->dispatch($job);
            }

            $lock = new RedisLock($queue->getConnection(), 'resilient-storage:dispatch:'.$queue->getQueue($job->queue), 10);

            return $lock->get(function () use ($queue, $job, $operationUuid, $lock): bool {
                $limit = ReplicationAdmission::deliveryLimit();
                $remaining = $limit - $queue->size($job->queue);
                $now = CarbonImmutable::now();

                // Immediate writes must respect the sweep's rotation for the last slot.
                if ($remaining < 1 || ($remaining === 1 && ReplicationAdmission::candidates($now, 1) !== [$operationUuid])) {
                    return false;
                }

                // A database row-lock wait can outlive our Redis lock.
                return ReplicationAdmission::reserve($operationUuid, $now)
                    && $queue->size($job->queue) < $limit
                    && $lock->isOwnedByCurrentProcess()
                    && $this->dispatch($job);
            });
        } catch (Throwable $failure) {
            // The authoritative mutation already committed. The sweep can retry.
            report($failure);

            return false;
        }
    }

    public function dispatchHealthMonitor(string $logicalDisk): bool
    {
        return $this->dispatch(new MonitorStorageHealth($logicalDisk));
    }

    public function dispatchRecoveryFinalization(string $logicalDisk, int $expectedEpoch): bool
    {
        return $this->dispatch(new FinalizeStorageRecovery($logicalDisk, $expectedEpoch));
    }

    private function dispatch(object $job): bool
    {
        try {
            $this->dispatcher->dispatch($job);

            return true;
        } catch (Throwable) {
            return false;
        }
    }
}
