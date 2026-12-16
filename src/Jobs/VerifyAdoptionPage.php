<?php

namespace Ephort\ResilientStorage\Jobs;

use Ephort\ResilientStorage\Adoption\AdoptionVerification;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;

/** Resume one deferred sweep page on the replication queue, never on a health worker. */
final class VerifyAdoptionPage implements ShouldQueue
{
    use Queueable;

    public int $tries = 1;

    public int $timeout;

    public function __construct(public readonly string $disk, public readonly string $uuid)
    {
        $this->connection = InspectAdoptionItem::configuredConnection();
        $this->queue = InspectAdoptionItem::configuredQueue();
        $this->timeout = max(1, (int) config('resilient-storage.timeouts.job', 330));
    }

    public function handle(AdoptionVerification $verification): void
    {
        if (FailoverState::query()->useWritePdo()->where('logical_disk', $this->disk)->where('adoption_uuid', $this->uuid)->exists()) {
            $verification->advance($this->disk, $this->uuid);
        }
    }
}
