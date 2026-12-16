<?php

namespace Ephort\ResilientStorage\Jobs;

use Carbon\CarbonImmutable;
use Closure;
use Ephort\ResilientStorage\Adoption\AdoptionReplication;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Exceptions\ReplicationExecutionException;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationAdmission;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\SensitiveMessageSanitizer;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Bus\Queueable;
use Illuminate\Container\Container;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\Jobs\RedisJob;
use Throwable;

final class ReplicateStorageOperation implements ShouldQueue
{
    use InteractsWithQueue;
    use Queueable;

    public int $tries;

    public int $timeout;

    public function __construct(public readonly string $operationUuid)
    {
        $this->connection = $this->configuredString('resilient-storage.queue.connection');
        $this->queue = $this->configuredString('resilient-storage.queue.name');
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
        ReplicationOutbox $outbox,
        ReplicationExecutor $executor,
        ?EventDispatcher $events = null,
        ?SensitiveMessageSanitizer $sanitizer = null,
    ): void {
        $now = CarbonImmutable::now();
        $lease = $outbox->claim($this->operationUuid, $now);

        if ($lease === null) {
            $nextClaimAt = $outbox->nextClaimAt($this->operationUuid);

            if ($nextClaimAt?->isAfter($now)) {
                $this->release(max(1, $nextClaimAt->getTimestamp() - $now->getTimestamp()));
            }

            return;
        }

        try {
            $adopted = $outbox->applyAndComplete(
                lease: $lease,
                createOnly: function (ReplicationOperation $operation, Closure $guard): ReplicationOperation {
                    $this->container()->make(AdoptionReplication::class)->copy($operation, $guard);

                    return $operation;
                },
                callback: function (ReplicationOperation $operation) use ($executor): void {
                    try {
                        $result = match ($operation->operation_type) {
                            ReplicationOperationType::Copy => $executor->copyObject(
                                sourceDisk: $this->requiredBackend($operation->source_backend, 'source'),
                                targetDisk: $operation->target_backend,
                                path: $operation->path,
                                expectedIdentity: new ReplicationIdentity(
                                    generation: $operation->generation,
                                    checksum: $operation->checksum ?? '',
                                    contentType: $this->metadataString($operation, 'content_type')
                                        ?? $this->metadataString($operation, 'mime_type'),
                                    visibility: $this->metadataString($operation, 'visibility'),
                                    metadata: $this->scalarMetadata($operation),
                                    operationUuid: $operation->uuid,
                                ),
                            ),
                            ReplicationOperationType::Delete => $executor->deleteObject(
                                targetDisk: $operation->target_backend,
                                path: $operation->path,
                                expectedGeneration: $operation->generation,
                            ),
                        };

                    } catch (ReplicationExecutionException $failure) {
                        throw $failure;
                    } catch (Throwable $failure) {
                        // Only the executor can supply provider evidence. Database and
                        // cache failures outside this callback are not remote outages.
                        $cause = ProviderFailureClassifier::exception($failure);
                        throw new ReplicationExecutionException(
                            message: $failure::class,
                            retryable: $cause !== ProviderFailure::Permanent,
                            cause: $cause,
                        );
                    }

                    if (! $result->successful) {
                        throw new ReplicationExecutionException(
                            message: $result->message,
                            retryable: $result->retryable,
                            unavailable: $result->unavailable,
                            unavailableBackend: $result->unavailableBackend ?? $result->affectedBackend,
                            cause: $result->cause,
                        );
                    }
                },
            );
        } catch (OperationLeaseLostException) {
            return;
        } catch (Throwable $failure) {
            $cause = $failure instanceof ReplicationExecutionException ? $failure->cause : null;
            $retryable = $cause !== ProviderFailure::Permanent
                && (! $failure instanceof ReplicationExecutionException || $failure->retryable);
            $operation = ReplicationOperation::query()->find($this->operationUuid);
            $error = $failure instanceof ReplicationExecutionException && $operation instanceof ReplicationOperation
                ? ($sanitizer ?? new SensitiveMessageSanitizer)->forDisks(
                    message: $failure->getMessage(),
                    physicalDisks: array_values(array_filter([
                        $operation->source_backend,
                        $operation->target_backend,
                    ], 'is_string')),
                    fallback: 'Replication execution failed.',
                )
                : $failure::class;

            $affected = $failure instanceof ReplicationExecutionException ? $failure->unavailableBackend : null;
            $unavailable = $cause === ProviderFailure::Unavailable
                || ($failure instanceof ReplicationExecutionException && $failure->unavailable);
            if ($retryable && $operation && $failure instanceof ReplicationExecutionException && $this->waitingForProvider(
                operation: $operation, unavailable: $unavailable, affected: $affected, cause: $cause,
            )) {
                $at = CarbonImmutable::now();
                $outbox->releaseForRetry(lease: $lease, sanitizedError: $error, at: $at, availableAt: $at, charge: false);

                return;
            }

            $contention = $failure instanceof StorageObjectLockTimeoutException;
            $budget = max(1, (int) config('resilient-storage.queue.max_attempts', 5));
            if ($retryable && ($contention || $lease->executionAttempt < $budget)) {
                $delay = $contention
                    ? max(1, (int) config('resilient-storage.queue.contention_delay', 10))
                    : $this->delayForAttempt($lease->executionAttempt);
                $outbox->releaseForRetry(
                    lease: $lease,
                    sanitizedError: $error,
                    at: CarbonImmutable::now(),
                    availableAt: CarbonImmutable::now()->addSeconds($delay),
                    charge: ! $contention,
                    reserveDelivery: ! $contention,
                );
                if (! $contention) {
                    $this->release($delay);
                }

                return;
            }

            $failed = $outbox->failPermanently(
                lease: $lease,
                sanitizedError: $error,
                at: CarbonImmutable::now(),
            );
            if ($failed && $operation instanceof ReplicationOperation) {
                $events?->dispatch(new StorageReplicationPermanentlyFailed(
                    logicalDisk: $operation->logical_disk,
                    backendRole: $this->failureRole($operation, $affected),
                    epoch: $operation->state_epoch,
                    operationUuid: $operation->uuid,
                    generation: $operation->generation,
                    context: ['reason' => $error],
                ));
            }

            return;
        }

        if ($adopted instanceof ReplicationOperation && $adopted->adoption_uuid !== null && $this->job instanceof RedisJob) {
            $this->container()->make(StorageJobDispatcher::class)->refillAdoption(
                $adopted->logical_disk, $adopted->adoption_uuid, reconcile: true,
            );
        }
    }

    public function failed(?Throwable $failure): void
    {
        $error = $failure instanceof Throwable ? $failure::class : 'Queue job failed.';
        $container = $this->container();
        $recorded = $container->make(ReplicationOutbox::class)->recordQueueFailure($this->operationUuid, $error);
        $operation = ReplicationOperation::query()->find($this->operationUuid);

        if ($recorded && $operation instanceof ReplicationOperation) {
            $container->make(EventDispatcher::class)->dispatch(new StorageMaintenanceFailed(
                job: self::class,
                logicalDisk: $operation->logical_disk,
                expectedEpoch: $operation->state_epoch,
                reason: $error,
            ));
        }
    }

    private function waitingForProvider(ReplicationOperation $operation, bool $unavailable, ?string $affected, ?ProviderFailure $cause): bool
    {
        if ($unavailable || $cause === ProviderFailure::Throttled) {
            $dependencies = array_filter([$operation->target_backend, $operation->source_backend]);
            if ($affected !== null && ! in_array($affected, $dependencies, true)) {
                return false;
            }

            // An ambiguous transport outage gates both ends until independent probes
            // can clear them. It is not evidence for changing routing authority.
            $at = CarbonImmutable::now();
            if ($cause === ProviderFailure::Throttled) {
                return ProviderRecovery::throttled(
                    disk: $operation->logical_disk,
                    dependencies: $affected === null ? array_values($dependencies) : [$affected],
                    at: $at,
                );
            }
            foreach ($dependencies as $backend) {
                if ($affected === null || $affected === $backend) {
                    ProviderRecovery::suspend(logicalDisk: $operation->logical_disk, backend: $backend, at: $at);
                }
            }

            return true;
        }

        if ($cause === ProviderFailure::Signaled) {
            return false;
        }

        // A probe may have confirmed downtime while rclone was still running.
        $state = FailoverState::query()->where('logical_disk', $operation->logical_disk)->firstOrFail();

        return ReplicationAdmission::blocked($state, $operation);
    }

    private function delayForAttempt(int $attempt): int
    {
        $backoff = $this->backoff();

        return $backoff[min(max(0, $attempt - 1), count($backoff) - 1)];
    }

    private function requiredBackend(?string $backend, string $role): string
    {
        if ($backend === null || $backend === '') {
            throw new ReplicationExecutionException("Replication operation has no {$role} backend.", false);
        }

        return $backend;
    }

    private function metadataString(ReplicationOperation $operation, string $key): ?string
    {
        $value = $operation->object_metadata[$key] ?? null;

        return is_string($value) && $value !== '' ? $value : null;
    }

    /** @return array<string, bool|float|int|string|null> */
    private function scalarMetadata(ReplicationOperation $operation): array
    {
        $metadata = $operation->object_metadata['metadata'] ?? [];

        if (! is_array($metadata)) {
            return [];
        }

        return array_filter(
            $metadata,
            fn (mixed $value): bool => is_scalar($value) || $value === null,
        );
    }

    private function configuredString(string $key): ?string
    {
        $value = config($key);

        return is_string($value) && $value !== '' ? $value : null;
    }

    private function failureRole(ReplicationOperation $operation, ?string $affected): BackendRole
    {
        $preferred = FailoverState::query()
            ->where('logical_disk', $operation->logical_disk)
            ->value('preferred_backend');

        return ($affected ?? $operation->target_backend) === $preferred
            ? BackendRole::Preferred
            : BackendRole::Fallback;
    }

    private function container(): Container
    {
        return Container::getInstance();
    }
}
