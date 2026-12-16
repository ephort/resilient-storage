<?php

namespace Ephort\ResilientStorage\Jobs;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptedFailback;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageRecovered;
use Ephort\ResilientStorage\Events\StorageVerificationFailed;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\SensitiveMessageSanitizer;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Bus\Queueable;
use Illuminate\Cache\Lock as CacheLock;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Container\Container;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\Jobs\RedisJob;
use Throwable;

final class FinalizeStorageRecovery implements ShouldQueue
{
    use InteractsWithQueue;
    use Queueable;

    public int $tries;

    public int $timeout;

    private bool $nextPage = false;

    public function __construct(
        public readonly string $logicalDisk,
        public readonly int $expectedEpoch,
    ) {
        $connection = config('resilient-storage.queue.connection');
        $queue = config('resilient-storage.queue.name');
        $this->connection = is_string($connection) && $connection !== '' ? $connection : null;
        $this->queue = is_string($queue) && $queue !== '' ? $queue : null;
        $this->tries = max(1, (int) config('resilient-storage.queue.max_attempts', 5));
        $this->timeout = max(1, (int) config('resilient-storage.timeouts.job', 330));
    }

    /** @return list<int> */
    public function backoff(): array
    {
        $backoff = config('resilient-storage.retry_backoff', [10, 30, 60, 300, 900]);

        return is_array($backoff)
            ? array_values(array_map(fn (mixed $delay): int => max(1, (int) $delay), $backoff))
            : [10];
    }

    public function handle(
        StorageStateManager $states,
        ReplicationOutbox $outbox,
        ReplicationExecutor $executor,
        ?EventDispatcher $events = null,
        ?SensitiveMessageSanitizer $sanitizer = null,
    ): void {
        $lock = $this->verificationLock();

        if (! $lock->get()) {
            return;
        }

        try {
            $this->nextPage = false;
            $this->finalize(
                lock: $lock,
                states: $states,
                outbox: $outbox,
                executor: $executor,
                events: $events,
                sanitizer: $sanitizer,
            );
        } finally {
            $lock->release();
        }
        if ($this->nextPage && $this->job instanceof RedisJob) {
            app(StorageJobDispatcher::class)->dispatchRecoveryFinalization($this->logicalDisk, $this->expectedEpoch, refill: true);
        }
    }

    private function verificationLock(): CacheLock
    {
        $store = config('resilient-storage.locks.store');
        $cache = Container::getInstance()->make(CacheFactory::class);
        $repository = $cache->store(is_string($store) && $store !== '' ? $store : null);
        $provider = $repository instanceof CacheRepository ? $repository->getStore() : null;

        if (! $provider instanceof LockProvider) {
            throw new InvalidStorageConfigurationException('The configured cache store must support atomic locks.');
        }

        $prefix = (string) config('resilient-storage.locks.prefix', 'resilient-storage');
        $key = $prefix.':recovery-verification:'.hash('sha256', $this->logicalDisk."\0".$this->expectedEpoch);
        $ttl = max($this->timeout + 1, (int) config('resilient-storage.locks.ttl_seconds', 420));
        $lock = $provider->lock($key, $ttl);

        if (! $lock instanceof CacheLock) {
            throw new InvalidStorageConfigurationException('The configured cache lock cannot verify lock ownership.');
        }

        return $lock;
    }

    private function finalize(
        CacheLock $lock,
        StorageStateManager $states,
        ReplicationOutbox $outbox,
        ReplicationExecutor $executor,
        ?EventDispatcher $events,
        ?SensitiveMessageSanitizer $sanitizer,
    ): void {
        $mapping = LogicalDiskMapping::fromConfig($this->logicalDisk);
        $state = $states->current($this->logicalDisk);

        if ($state->epoch !== $this->expectedEpoch
            || in_array($state->recoveryPhase, [RecoveryPhase::Idle, RecoveryPhase::Blocked], true)) {
            return;
        }

        if (! $mapping->automaticFailback
            || $state->preferredConsecutiveFailures > 0
            || $state->preferredCircuitOpenUntil?->isAfter(CarbonImmutable::now()) === true) {
            $states->cancelRecovery($mapping, $this->expectedEpoch);

            return;
        }

        if (! $states->readyForVerification($this->logicalDisk, $this->expectedEpoch)
            || $outbox->hasUnfinishedWork($this->logicalDisk)) {
            return;
        }

        if ($state->recoveryPhase === RecoveryPhase::Recovering) {
            $transition = $states->beginVerification($this->logicalDisk, $this->expectedEpoch);

            if ($transition->outcome !== StateTransitionOutcome::Applied) {
                return;
            }

            $state = $transition->state;
        }

        if ($state->recoveryPhase === RecoveryPhase::Verifying) {
            $result = $state->adoptedNamespace !== null
                ? app(AdoptedFailback::class)->advance($this->logicalDisk, $this->expectedEpoch, $lock)
                : $executor->verifyOneWay(
                    sourceDisk: $mapping->fallbackBackend,
                    targetDisk: $mapping->preferredBackend,
                    scope: new ReplicationScope,
                );

            if ($result === null || ! $lock->isOwnedByCurrentProcess()) {
                return;
            }
            if ($result === true) {
                $this->nextPage = true;

                return;
            }

            if (! $result->successful) {
                $affected = $result->unavailableBackend ?? $result->affectedBackend;
                $transition = $states->recordVerificationFailed(
                    logicalDisk: $this->logicalDisk,
                    expectedEpoch: $this->expectedEpoch,
                    retryable: $result->retryable,
                    unavailable: $result->unavailable,
                    unavailableBackend: $affected,
                );

                if ($transition->outcome === StateTransitionOutcome::Applied) {
                    $reason = ($sanitizer ?? new SensitiveMessageSanitizer)->forDisks(
                        message: $result->message,
                        physicalDisks: [$mapping->fallbackBackend, $mapping->preferredBackend],
                        fallback: 'Recovery verification failed.',
                    );
                    $events?->dispatch(new StorageVerificationFailed(
                        logicalDisk: $this->logicalDisk,
                        backendRole: $affected === $mapping->fallbackBackend ? BackendRole::Fallback : BackendRole::Preferred,
                        epoch: $this->expectedEpoch,
                        operationUuid: null,
                        context: ['reason' => $reason, 'retryable' => $result->retryable],
                    ));
                }

                return;
            }

            $transition = $states->recordVerificationSucceeded(
                logicalDisk: $this->logicalDisk,
                expectedEpoch: $this->expectedEpoch,
                at: CarbonImmutable::now(),
            );

            if ($transition->outcome !== StateTransitionOutcome::Applied) {
                if ($transition->outcome === StateTransitionOutcome::PreferredUnhealthy) {
                    $states->cancelRecovery($mapping, $this->expectedEpoch);
                }

                return;
            }
        }

        $transition = $states->completeFailback($mapping, $this->expectedEpoch);

        if ($transition->outcome === StateTransitionOutcome::PreferredUnhealthy) {
            $states->cancelRecovery($mapping, $this->expectedEpoch);
        } elseif ($transition->outcome === StateTransitionOutcome::Applied) {
            $events?->dispatch(new StorageRecovered(
                logicalDisk: $this->logicalDisk,
                backendRole: BackendRole::Preferred,
                epoch: $transition->state->epoch,
                context: ['verified_epoch' => $this->expectedEpoch],
            ));
        }
    }

    public function failed(?Throwable $failure): void
    {
        Container::getInstance()->make(EventDispatcher::class)->dispatch(new StorageMaintenanceFailed(
            job: self::class,
            logicalDisk: $this->logicalDisk,
            expectedEpoch: $this->expectedEpoch,
            reason: $failure instanceof Throwable ? $failure::class : 'Queue job failed.',
        ));
    }
}
