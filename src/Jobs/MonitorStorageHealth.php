<?php

namespace Ephort\ResilientStorage\Jobs;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageRecoveryStarted;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Bus\Queueable;
use Illuminate\Container\Container;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\InteractsWithQueue;
use Throwable;

final class MonitorStorageHealth implements ShouldQueue
{
    use InteractsWithQueue;
    use Queueable;

    public int $tries = 1;

    public int $timeout;

    private ?CarbonImmutable $scheduledAt = null;

    public function __construct(public readonly string $logicalDisk)
    {
        $this->scheduledAt = CarbonImmutable::now();
        $healthConnection = config('resilient-storage.queue.health_connection');
        $healthQueue = config('resilient-storage.queue.health_name');
        $connection = is_string($healthConnection) && $healthConnection !== ''
            ? $healthConnection
            : config('resilient-storage.queue.connection');
        $queue = is_string($healthQueue) && $healthQueue !== ''
            ? $healthQueue
            : config('resilient-storage.queue.name');
        $this->connection = is_string($connection) && $connection !== '' ? $connection : null;
        $this->queue = is_string($queue) && $queue !== '' ? $queue : null;
        $this->timeout = max(1, (int) config('resilient-storage.timeouts.health_job', 1020));
    }

    public function handle(
        StorageHealthProbe $probe,
        StorageStateManager $states,
        StorageJobDispatcher $jobs,
        ?EventDispatcher $events = null,
    ): void {
        $mapping = LogicalDiskMapping::fromConfig($this->logicalDisk);
        $observed = false;
        $failure = null;

        foreach (BackendRole::cases() as $role) {
            $started = CarbonImmutable::now();
            if (! $states->reserveProbe(mapping: $mapping, role: $role, at: $started, scheduledAt: $this->scheduledAt)) {
                continue;
            }

            try {
                $result = $probe->probe($mapping->backend($role));
            } catch (Throwable $exception) {
                $failure ??= $exception;
                $result = HealthProbeResult::unhealthy('Capability probe failed.');
            }
            $states->finishProbe(mapping: $mapping, role: $role, started: $started, result: $result);
            if ($result->cause === ProviderFailure::Permanent) {
                $events?->dispatch(new StorageMaintenanceFailed(
                    job: self::class,
                    logicalDisk: $this->logicalDisk,
                    expectedEpoch: null,
                    reason: "Permanent capability failure on {$role->value} backend.",
                ));
            }
            $observed = true;
        }

        if ($failure !== null) {
            throw $failure;
        }

        if (! $observed) {
            return;
        }

        $observedAt = CarbonImmutable::now();
        $state = $states->current($mapping->logicalDisk);
        if ($state->adoptionUuid !== null) {
            if (Adoption::query()->useWritePdo()->whereKey($state->adoptionUuid)
                ->whereIn('status', ['running', 'verifying'])->where('waiting_for_probe', true)->exists()) {
                $jobs->dispatchAdoptionVerification($mapping->logicalDisk, $state->adoptionUuid);
            }

            return;
        }
        $preferredHealthy = $state->preferredConsecutiveFailures === 0
            && $state->preferredCircuitOpenUntil?->isAfter($observedAt) !== true;

        if (! $preferredHealthy) {
            if ($state->activeBackend === $mapping->fallbackBackend
                && ! in_array($state->recoveryPhase, [RecoveryPhase::Idle, RecoveryPhase::Blocked], true)) {
                $states->cancelRecovery($mapping, $state->epoch);
            }

            return;
        }

        if (! $mapping->automaticFailback || $state->activeBackend !== $mapping->fallbackBackend) {
            return;
        }

        if ($state->recoveryPhase === RecoveryPhase::Blocked) {
            return;
        }

        if ($state->recoveryPhase === RecoveryPhase::Idle) {
            $transition = $states->beginRecovery($mapping, $state->epoch, $observedAt);

            if ($transition->outcome !== StateTransitionOutcome::Applied) {
                return;
            }

            $state = $transition->state;
            $events?->dispatch(new StorageRecoveryStarted(
                logicalDisk: $mapping->logicalDisk,
                backendRole: BackendRole::Preferred,
                epoch: $state->epoch,
                context: ['source_role' => BackendRole::Fallback->value],
            ));
        }

        if ($states->readyForVerification($mapping->logicalDisk, $state->epoch)
            && ! app(ReplicationOutbox::class)->hasUnfinishedWork($mapping->logicalDisk)) {
            $jobs->dispatchRecoveryFinalization($mapping->logicalDisk, $state->epoch);
        }
    }

    public function failed(?Throwable $failure): void
    {
        Container::getInstance()->make(EventDispatcher::class)->dispatch(new StorageMaintenanceFailed(
            job: self::class,
            logicalDisk: $this->logicalDisk,
            expectedEpoch: null,
            reason: $failure instanceof Throwable ? $failure::class : 'Queue job failed.',
        ));
    }
}
