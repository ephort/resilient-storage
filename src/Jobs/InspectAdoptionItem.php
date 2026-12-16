<?php

namespace Ephort\ResilientStorage\Jobs;

use Ephort\ResilientStorage\Adoption\AdoptionInspector;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\Jobs\RedisJob;

final class InspectAdoptionItem implements ShouldQueue
{
    use InteractsWithQueue;
    use Queueable;

    public int $tries = 1;

    public int $timeout;

    public function __construct(public readonly int $itemId, public readonly string $token)
    {
        $this->connection = self::configuredConnection();
        $this->queue = self::configuredQueue();
        $this->timeout = max(1, (int) config('resilient-storage.timeouts.job', 330));
    }

    public static function configuredConnection(): ?string
    {
        $value = config('resilient-storage.queue.connection');

        return is_string($value) && $value !== '' ? $value : null;
    }

    public static function configuredQueue(): ?string
    {
        $value = config('resilient-storage.queue.name');

        return is_string($value) && $value !== '' ? $value : null;
    }

    public function handle(AdoptionInspector $inspector): void
    {
        $work = $inspector->inspect($this->itemId, $this->token);
        if ($work !== null && $this->job instanceof RedisJob) {
            [$layout, $lease] = $work;
            $dispatcher = app(StorageJobDispatcher::class);
            if ($lease->operation_uuid !== null) {
                $dispatcher->dispatchReplication($lease->operation_uuid);
            } else {
                $dispatcher->refillAdoption($layout->mapping->logicalDisk, $lease->adoption_uuid);
            }
        }
    }
}
