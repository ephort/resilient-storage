<?php

namespace Ephort\ResilientStorage\Support;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Jobs\InspectAdoptionItem;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Jobs\VerifyAdoptionPage;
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

            return $this->admit($job->connection, $job->queue, $operationUuid,
                fn (CarbonImmutable $now) => ReplicationAdmission::reserve($operationUuid, $now) ? $job : null);
        } catch (Throwable $failure) {
            // The authoritative mutation already committed. The sweep can retry.
            report($failure);

            return false;
        }
    }

    /** Replace one finished Redis delivery. The sweep remains the durable recovery path. */
    public function refillAdoption(string $disk, string $uuid, bool $reconcile = false): void
    {
        try {
            $coordinator = app(AdoptionCoordinator::class);
            if ($reconcile) {
                $coordinator->reconcile($disk, $uuid);
            }
            $this->dispatchAdoption($disk, $uuid, $coordinator);
        } catch (Throwable) {
            // A failed refill must never charge the completed operation another attempt.
        }
    }

    public function dispatchAdoption(string $disk, string $uuid, AdoptionCoordinator $coordinator): bool
    {
        try {
            return $this->admit(
                InspectAdoptionItem::configuredConnection(),
                InspectAdoptionItem::configuredQueue(),
                null,
                function () use ($coordinator, $disk, $uuid): ?InspectAdoptionItem {
                    $item = $coordinator->claim($disk, $uuid);

                    return $item?->lease_token !== null ? new InspectAdoptionItem($item->id, $item->lease_token) : null;
                },
            );
        } catch (Throwable) {
            // The sweep recovers expired leases. Claim errors may contain object keys.
            return false;
        }
    }

    /** @param callable(CarbonImmutable): ?object $claim */
    private function admit(?string $connection, ?string $name, ?string $operationUuid, callable $claim, bool $refill = false): bool
    {
        // Only Laravel's bus is known to deliver through this queue factory.
        $queue = $this->dispatcher instanceof LaravelDispatcher ? $this->queues->connection($connection) : null;
        if (! $queue instanceof RedisQueue) {
            $job = $claim(CarbonImmutable::now());

            return $job !== null && $this->dispatch($job);
        }

        $lock = new RedisLock($queue->getConnection(), 'resilient-storage:dispatch:'.$queue->getQueue($name), 10);

        return $lock->get(function () use ($queue, $name, $operationUuid, $claim, $lock, $refill): bool {
            $limit = ReplicationAdmission::deliveryLimit();
            $size = $queue->size($name);
            // The currently reserved finalizer counts as one. Yield to queued work.
            if ($refill && $size > 1) {
                return false;
            }
            $remaining = $limit - $size;
            $now = CarbonImmutable::now();

            // Maintenance may take the last slot only when no replication is due.
            $expected = $operationUuid === null ? [] : [$operationUuid];
            if ($remaining < 1 || ($remaining === 1 && ReplicationAdmission::candidates($now, 1) !== $expected)) {
                return false;
            }

            // A database row-lock wait can outlive our Redis lock.
            $job = $claim($now);

            return $job !== null && $queue->size($name) < $limit
                && $lock->isOwnedByCurrentProcess()
                && $this->dispatch($job);
        });
    }

    public function dispatchAdoptionVerification(string $disk, string $uuid): bool
    {
        try {
            $job = new VerifyAdoptionPage($disk, $uuid);

            return $this->admit($job->connection, $job->queue, null, fn () => $job);
        } catch (Throwable) {
            return false;
        }
    }

    public function dispatchHealthMonitor(string $logicalDisk): bool
    {
        return $this->dispatch(new MonitorStorageHealth($logicalDisk));
    }

    public function dispatchRecoveryFinalization(string $logicalDisk, int $expectedEpoch, bool $refill = false): bool
    {
        try {
            $job = new FinalizeStorageRecovery($logicalDisk, $expectedEpoch);

            return $this->admit($job->connection, $job->queue, null, fn () => $job, $refill);
        } catch (Throwable) {
            return false;
        }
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
