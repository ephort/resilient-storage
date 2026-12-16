<?php

namespace Ephort\ResilientStorage\State;

use Carbon\CarbonImmutable;
use Closure;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Exceptions\ObjectPathHashCollisionException;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Exceptions\StorageMutationInsideTransactionException;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\OperationLease;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Cache\Lock as CacheLock;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\LockTimeoutException;
use Illuminate\Database\Connection;
use Illuminate\Database\DatabaseManager;
use Illuminate\Support\Str;
use InvalidArgumentException;

final class ReplicationOutbox
{
    public function __construct(
        private readonly DatabaseManager $database,
        private readonly CacheFactory $cache,
    ) {}

    /**
     * @template T
     *
     * @param  array<string, mixed>  $objectMetadata
     * @param  Closure(StorageMutation): T  $callback
     * @return T
     */
    public function withPreparedMutation(
        LogicalDiskMapping $mapping,
        string $path,
        ReplicationOperationType $type,
        ?string $checksum,
        array $objectMetadata,
        CarbonImmutable $at,
        Closure $callback,
    ): mixed {
        $connection = $this->connection();

        if ($connection->transactionLevel() > 0) {
            throw new StorageMutationInsideTransactionException('Storage mutation intent cannot start inside an existing transaction.');
        }

        $this->validateMutation(
            path: $path,
            type: $type,
            checksum: $checksum,
        );
        $lock = $this->lockProvider()->lock(
            $this->lockKey(logicalDisk: $mapping->logicalDisk, path: $path),
            $this->lockTtl(),
        );

        try {
            return $lock->block($this->lockWait(), function () use (
                $connection,
                $mapping,
                $path,
                $type,
                $checksum,
                $objectMetadata,
                $at,
                $callback,
            ): mixed {
                $mutation = $connection->transaction(
                    fn (): StorageMutation => $this->prepareMutation(
                        mapping: $mapping,
                        path: $path,
                        type: $type,
                        checksum: $checksum,
                        objectMetadata: $objectMetadata,
                        at: $at,
                    ),
                    3,
                );

                return $callback($mutation);
            });
        } catch (LockTimeoutException $exception) {
            throw new StorageObjectLockTimeoutException(
                "Timed out acquiring the mutation lock for [{$mapping->logicalDisk}:{$path}].",
                previous: $exception,
            );
        }
    }

    public function markAuthoritativeApplied(
        string $uuid,
        LogicalDiskMapping $mapping,
        string $backend,
        CarbonImmutable $at,
    ): bool {
        $mapping->roleOf($backend);

        return $this->connection()->transaction(function () use ($uuid, $mapping, $backend, $at): bool {
            $operation = $this->lockedOperation($uuid);

            if ($operation->logical_disk !== $mapping->logicalDisk) {
                throw new InvalidLogicalDiskMappingException("Operation [{$uuid}] does not belong to [{$mapping->logicalDisk}].");
            }

            $object = ObjectState::query()->lockForUpdate()->findOrFail($operation->storage_object_state_id);
            if ($object->generation !== $operation->generation || $object->latest_operation_uuid !== $uuid) {
                return $this->markSuperseded($operation);
            }

            if ($operation->status !== ReplicationStatus::Preparing) {
                return false;
            }

            if ($operation->authoritative_backend !== null) {
                if ($operation->authoritative_backend !== $backend) {
                    throw new InvalidLogicalDiskMappingException("Operation [{$uuid}] already has a different authoritative backend.");
                }

                return false;
            }

            if ($operation->operation_type === ReplicationOperationType::Copy) {
                $object->desired_state = DesiredObjectState::Present;
                $object->checksum = $operation->checksum;
                $object->tombstoned_at = null;
                $object->save();
            }

            $operation->authoritative_backend = $backend;
            $operation->source_backend = $operation->operation_type === ReplicationOperationType::Copy ? $backend : null;
            $operation->target_backend = $mapping->oppositeOf($backend);
            $operation->source_applied_at = $at;
            $operation->save();

            return true;
        }, 3);
    }

    public function markPending(
        string $uuid,
        ?string $sanitizedError,
        CarbonImmutable $availableAt,
    ): bool {
        return $this->connection()->transaction(function () use ($uuid, $sanitizedError, $availableAt): bool {
            $operation = $this->lockedOperation($uuid);

            if (! $this->isCurrentOperation($operation)) {
                return $this->markSuperseded($operation);
            }

            if ($operation->status !== ReplicationStatus::Preparing || $operation->source_applied_at === null) {
                return false;
            }

            $operation->status = ReplicationStatus::Pending;
            $operation->available_at = $availableAt;
            $operation->last_error = $sanitizedError;
            $operation->save();

            return true;
        }, 3);
    }

    public function failStandby(string $uuid, string $reason): bool
    {
        return $this->connection()->transaction(function () use ($uuid, $reason): bool {
            $operation = $this->lockedOperation($uuid);
            if ($operation->status !== ReplicationStatus::Preparing || $operation->source_applied_at === null
                || ! $this->isCurrentOperation($operation)) {
                return false;
            }

            $operation->status = ReplicationStatus::Failed;
            $operation->last_error = $reason;
            $operation->execution_failures++;
            $operation->save();

            return true;
        }, 3);
    }

    public function completeSynchronously(string $uuid, CarbonImmutable $at): bool
    {
        return $this->connection()->transaction(function () use ($uuid, $at): bool {
            $operation = $this->lockedOperation($uuid);

            if (! $this->isCurrentOperation($operation)) {
                return $this->markSuperseded($operation);
            }

            if ($operation->status !== ReplicationStatus::Preparing || $operation->source_applied_at === null) {
                return false;
            }

            $operation->status = ReplicationStatus::Completed;
            $operation->target_applied_at = $at;
            $operation->completed_at = $at;
            $operation->save();

            return true;
        }, 3);
    }

    /** @param Closure(CacheLock): void $callback */
    public function withAdoptionLock(string $disk, string $path, Closure $callback): void
    {
        if ($this->connection()->transactionLevel() !== 0) {
            throw new StorageMutationInsideTransactionException('Adoption cannot run inside a transaction.');
        }
        $lock = $this->lockProvider()->lock($this->lockKey($disk, $path), $this->lockTtl());
        if (! $lock instanceof CacheLock) {
            throw new InvalidStorageConfigurationException('Adoption requires verifiable object locks.');
        }
        $lock->block($this->lockWait(), fn () => $callback($lock));
    }

    public function claim(string $uuid, CarbonImmutable $at): ?OperationLease
    {
        $disk = ReplicationOperation::query()->whereKey($uuid)->value('logical_disk');
        if (! is_string($disk)) {
            return null;
        }

        return $this->connection()->transaction(function () use ($uuid, $at, $disk): ?OperationLease {
            $state = FailoverState::query()->where('logical_disk', $disk)->lockForUpdate()->firstOrFail();
            $operation = $this->lockedOperation($uuid);

            if (! $this->isCurrentOperation($operation)) {
                $this->markSuperseded($operation);

                return null;
            }

            if (! $this->eligibleForClaim($operation, $at)) {
                return null;
            }

            $operation->dispatch_until = null;
            if (ReplicationAdmission::blocked($state, $operation)
                || ! ReplicationAdmission::capacity(state: $state, operation: $operation, at: $at, includeDispatched: false)) {
                $operation->status = ReplicationStatus::Pending;
                $this->clearLease($operation);
                $operation->save();

                return null;
            }

            $token = (string) Str::uuid();
            $expiresAt = $at->addSeconds($this->leaseSeconds());
            $operation->status = ReplicationStatus::Processing;
            $operation->attempts++;
            $operation->lease_token = $token;
            $operation->lease_expires_at = $expiresAt;
            $operation->processing_started_at = $at;
            $operation->save();

            return new OperationLease(
                operationUuid: $uuid,
                token: $token,
                generation: $operation->generation,
                attempt: $operation->attempts,
                expiresAt: $expiresAt,
                executionAttempt: $operation->execution_failures + 1,
            );
        }, 3);
    }

    public function nextClaimAt(string $uuid): ?CarbonImmutable
    {
        $operation = ReplicationOperation::query()->find($uuid);

        if (! $operation instanceof ReplicationOperation) {
            return null;
        }

        $state = FailoverState::query()->where('logical_disk', $operation->logical_disk)->firstOrFail();
        if (ReplicationAdmission::blocked($state, $operation)) {
            return null;
        }

        if ($operation->status === ReplicationStatus::Pending) {
            return $operation->available_at === null
                ? CarbonImmutable::now()
                : CarbonImmutable::instance($operation->available_at);
        }

        return $operation->status === ReplicationStatus::Processing && $operation->lease_expires_at !== null
            ? CarbonImmutable::instance($operation->lease_expires_at)
            : null;
    }

    /** @return list<string> */
    public function dispatchableUuids(CarbonImmutable $at, int $limit): array
    {
        if ($limit < 1) {
            return [];
        }

        return ReplicationAdmission::candidates($at, $limit);
    }

    /** @return list<string> */
    public function staleUnfinishedUuids(CarbonImmutable $before, int $limit): array
    {
        if ($limit < 1) {
            return [];
        }

        $currentOperations = ObjectState::query()
            ->whereNotNull('latest_operation_uuid')
            ->select('latest_operation_uuid');

        $uuids = ReplicationOperation::query()
            ->where(function ($query) use ($before): void {
                $query->whereIn('status', [ReplicationStatus::Pending->value, ReplicationStatus::Processing->value])
                    ->orWhere(fn ($q) => $q->where('status', ReplicationStatus::Preparing->value)->where('created_at', '<=', $before));
            })
            ->whereNotIn('uuid', $currentOperations)
            ->orderBy('created_at')
            ->limit($limit)
            ->pluck('uuid')
            ->all();

        return array_values(array_filter($uuids, 'is_string'));
    }

    /** @return list<string> */
    public function abandonedPreparingUuids(CarbonImmutable $before, int $limit): array
    {
        if ($limit < 1) {
            return [];
        }

        $currentOperations = ObjectState::query()
            ->whereNotNull('latest_operation_uuid')
            ->select('latest_operation_uuid');
        $uuids = ReplicationOperation::query()
            ->where('status', ReplicationStatus::Preparing->value)
            ->where('created_at', '<=', $before)
            ->whereIn('uuid', $currentOperations)
            ->where(fn ($q) => $q->whereNotNull('source_applied_at')
                ->orWhereIn('logical_disk', FailoverState::query()->where('preferred_suspended', false)
                    ->where('fallback_suspended', false)->select('logical_disk')))
            ->orderBy('available_at')
            ->orderBy('created_at')
            ->limit($limit)
            ->pluck('uuid')
            ->all();

        return array_values(array_filter($uuids, 'is_string'));
    }

    public function noteInspection(string $uuid, CarbonImmutable $at): void
    {
        // Rotate unresolved preparations behind uninspected work, even at limit one.
        ReplicationOperation::query()->whereKey($uuid)->where('status', ReplicationStatus::Preparing)
            ->whereNull('source_applied_at')->update(['available_at' => $at->format('Y-m-d H:i:s.u')]);
    }

    public function recordQueueFailure(string $uuid, string $sanitizedError): bool
    {
        return ReplicationOperation::query()
            ->whereKey($uuid)
            ->whereIn('status', [ReplicationStatus::Pending->value, ReplicationStatus::Processing->value])
            ->update(['last_error' => substr($sanitizedError, 0, 1000)]) === 1;
    }

    /**
     * @template T
     *
     * @param  Closure(ReplicationOperation): T  $callback
     * @param  (Closure(ReplicationOperation, Closure(): void): T)|null  $createOnly
     * @return T
     */
    public function applyAndComplete(OperationLease $lease, Closure $callback, ?Closure $createOnly = null): mixed
    {
        $operation = ReplicationOperation::query()->findOrFail($lease->operationUuid);
        $lock = $this->lockProvider()->lock(
            $this->lockKey(logicalDisk: $operation->logical_disk, path: $operation->path),
            $this->lockTtl(),
        );

        try {
            return $lock->block($this->lockWait(), function () use ($lease, $callback, $lock, $createOnly): mixed {
                $operation = $this->connection()->transaction(function () use ($lease): ?ReplicationOperation {
                    $operation = $this->requireLease($lease, CarbonImmutable::now());

                    if (! $this->isCurrentOperation($operation)) {
                        $this->markSuperseded($operation);

                        return null;
                    }

                    $state = FailoverState::query()->where('logical_disk', $operation->logical_disk)->firstOrFail();
                    if (ReplicationAdmission::blocked($state, $operation)) {
                        $operation->status = ReplicationStatus::Pending;
                        $this->clearLease($operation);
                        $operation->save();

                        return null;
                    }

                    return $operation;
                }, 3);

                if (! $operation instanceof ReplicationOperation) {
                    throw new OperationLeaseLostException("Operation [{$lease->operationUuid}] was deferred or superseded.");
                }

                if (isset($operation->adoption_uuid)) {
                    if (! $lock instanceof CacheLock || $createOnly === null) {
                        throw new InvalidStorageConfigurationException('Adoption requires guarded create-only replication.');
                    }
                    $guard = function () use ($lock, $lease): void {
                        $this->connection()->transaction(function () use ($lock, $lease): void {
                            $current = $this->requireLease($lease, CarbonImmutable::now());
                            $state = FailoverState::query()->where('logical_disk', $current->logical_disk)->firstOrFail();
                            if (! $this->isCurrentOperation($current) || ReplicationAdmission::blocked($state, $current)
                                || ! $lock->isOwnedByCurrentProcess()) {
                                throw new OperationLeaseLostException('Adoption replication ownership changed.');
                            }
                        }, 3);
                    };
                    $guard();
                    $result = $createOnly($operation, $guard);
                    $guard();
                } else {
                    $result = $callback($operation);
                }
                $completedAt = CarbonImmutable::now();

                $completed = $this->connection()->transaction(function () use ($lease, $completedAt, $operation): bool {
                    $state = FailoverState::query()->where('logical_disk', $operation->logical_disk)->lockForUpdate()->firstOrFail();
                    $operation = $this->requireLease($lease, CarbonImmutable::now());
                    if (isset($operation->adoption_uuid) && ReplicationAdmission::blocked($state, $operation)) {
                        throw new OperationLeaseLostException('Adoption replication ownership changed.');
                    }

                    if (! $this->isCurrentOperation($operation)) {
                        $this->markSuperseded($operation);

                        return false;
                    }

                    $operation->status = ReplicationStatus::Completed;
                    $operation->target_applied_at = $completedAt;
                    $operation->completed_at = $completedAt;
                    $this->clearLease($operation);
                    $operation->save();
                    foreach (array_filter([$operation->target_backend, $operation->source_backend]) as $backend) {
                        ProviderRecovery::completed($state, $backend);
                    }

                    return true;
                }, 3);

                if (! $completed) {
                    throw new OperationLeaseLostException("Operation [{$lease->operationUuid}] was superseded.");
                }

                return $result;
            });
        } catch (LockTimeoutException $exception) {
            throw new StorageObjectLockTimeoutException(
                "Timed out acquiring the operation lock for [{$operation->logical_disk}:{$operation->path}].",
                previous: $exception,
            );
        }
    }

    public function releaseForRetry(
        OperationLease $lease,
        string $sanitizedError,
        CarbonImmutable $at,
        CarbonImmutable $availableAt,
        bool $charge = true,
        bool $reserveDelivery = false,
    ): void {
        $this->connection()->transaction(function () use ($lease, $sanitizedError, $at, $availableAt, $charge, $reserveDelivery): void {
            $operation = $this->requireLease($lease, $at);

            if (! $this->isCurrentOperation($operation)) {
                $this->markSuperseded($operation);

                return;
            }

            $operation->status = ReplicationStatus::Pending;
            if ($charge) {
                $operation->execution_failures++;
            }
            $operation->last_error = $sanitizedError;
            $operation->available_at = $availableAt;
            $operation->dispatch_until = $reserveDelivery ? ReplicationAdmission::reservationExpiry($availableAt) : null;
            $this->clearLease($operation);
            $operation->save();
        }, 3);
    }

    public function failPermanently(OperationLease $lease, string $sanitizedError, CarbonImmutable $at): bool
    {
        return $this->connection()->transaction(function () use ($lease, $sanitizedError, $at): bool {
            $operation = $this->requireLease($lease, $at);

            if (! $this->isCurrentOperation($operation)) {
                $this->markSuperseded($operation);

                return false;
            }

            $operation->status = ReplicationStatus::Failed;
            $operation->execution_failures++;
            $operation->last_error = $sanitizedError;
            $operation->available_at = null;
            $this->clearLease($operation);
            $operation->save();

            return true;
        }, 3);
    }

    public function supersedeIfStale(string $uuid): bool
    {
        return $this->connection()->transaction(function () use ($uuid): bool {
            $operation = $this->lockedOperation($uuid);

            return ! $this->isCurrentOperation($operation) && $this->markSuperseded($operation);
        }, 3);
    }

    public function cancelAbandonedPreparing(
        string $uuid,
        string $reason,
        CarbonImmutable $at,
        bool $backendAbsenceVerified,
    ): bool {
        return $this->connection()->transaction(function () use ($uuid, $reason, $at, $backendAbsenceVerified): bool {
            $operation = $this->lockedOperation($uuid);

            if ($operation->status !== ReplicationStatus::Preparing) {
                return false;
            }

            $object = ObjectState::query()->lockForUpdate()->findOrFail($operation->storage_object_state_id);
            if ($object->generation !== $operation->generation || $object->latest_operation_uuid !== $uuid) {
                return $this->markSuperseded($operation);
            }

            if ($operation->operation_type !== ReplicationOperationType::Copy || $operation->source_applied_at !== null
                || ! $backendAbsenceVerified || $operation->created_at->addSeconds($this->preparingGrace())->isAfter($at)) {
                return false;
            }

            // Keep the generation fence and any earlier delete's tombstone.
            $object->desired_state = DesiredObjectState::Deleted;
            $object->checksum = null;
            $object->latest_operation_uuid = null;
            $object->tombstoned_at ??= $at;
            $object->save();

            $operation->status = ReplicationStatus::Cancelled;
            $operation->last_error = $reason;
            $operation->completed_at = $at;
            $operation->save();

            return true;
        }, 3);
    }

    public function isCurrent(string $uuid): bool
    {
        $operation = ReplicationOperation::query()->find($uuid);

        return $operation instanceof ReplicationOperation && $this->isCurrentOperation($operation);
    }

    public function isTombstoned(string $logicalDisk, string $path): bool
    {
        $pathHash = hash('sha256', $path);
        $object = ObjectState::query()->useWritePdo()
            ->where('logical_disk', $logicalDisk)
            ->where('path_hash', $pathHash)
            ->first();

        if (! $object instanceof ObjectState) {
            return false;
        }

        if ($object->path !== $path) {
            throw new ObjectPathHashCollisionException("Path hash collision detected for [{$logicalDisk}:{$path}].");
        }

        return $object->desired_state === DesiredObjectState::Deleted;
    }

    public function isReadableFrom(string $logicalDisk, string $path, string $backend): bool
    {
        // A lagging reader can miss a replacement or its preparing operation.
        $object = ObjectState::query()->useWritePdo()
            ->where('logical_disk', $logicalDisk)
            ->where('path_hash', hash('sha256', $path))
            ->first();

        if (! $object instanceof ObjectState) {
            return true;
        }

        if ($object->path !== $path) {
            throw new ObjectPathHashCollisionException("Path hash collision detected for [{$logicalDisk}:{$path}].");
        }

        if ($object->desired_state === DesiredObjectState::Deleted) {
            return false;
        }

        $operation = ReplicationOperation::query()->useWritePdo()->find($object->latest_operation_uuid);

        if (! $operation instanceof ReplicationOperation) {
            return true;
        }

        return match ($operation->status) {
            ReplicationStatus::Completed => true,
            ReplicationStatus::Pending,
            ReplicationStatus::Processing,
            ReplicationStatus::Failed => $operation->authoritative_backend === $backend,
            default => false,
        };
    }

    public function declaredVisibility(string $logicalDisk, string $path): ?string
    {
        $metadata = $this->declaredObjectMetadata($logicalDisk, $path);
        $visibility = $metadata['visibility'] ?? null;

        return is_string($visibility) && in_array($visibility, ['private', 'public'], true)
            ? $visibility
            : null;
    }

    /** @return array<string, mixed> */
    public function declaredObjectMetadata(string $logicalDisk, string $path): array
    {
        $object = ObjectState::query()->useWritePdo()
            ->where('logical_disk', $logicalDisk)
            ->where('path_hash', hash('sha256', $path))
            ->first();

        if (! $object instanceof ObjectState) {
            return [];
        }

        if ($object->path !== $path) {
            throw new ObjectPathHashCollisionException("Path hash collision detected for [{$logicalDisk}:{$path}].");
        }

        $operation = ReplicationOperation::query()->useWritePdo()->find($object->latest_operation_uuid);

        return is_array($operation?->object_metadata) ? $operation->object_metadata : [];
    }

    /** @return list<string> */
    public function tombstonedPaths(string $logicalDisk): array
    {
        return array_values(ObjectState::query()
            ->where('logical_disk', $logicalDisk)
            ->where('desired_state', DesiredObjectState::Deleted->value)
            ->get(['path'])
            ->map(fn (ObjectState $object): string => $object->path)
            ->all());
    }

    public function hasUnfinishedWork(
        string $logicalDisk,
        ?int $stateEpoch = null,
        ?string $excludingUuid = null,
    ): bool {
        return ReplicationOperation::query()
            ->where('logical_disk', $logicalDisk)
            ->when($stateEpoch !== null, fn ($query) => $query->where('state_epoch', $stateEpoch))
            ->when($excludingUuid !== null, fn ($query) => $query->where('uuid', '!=', $excludingUuid))
            ->where(function ($query) use ($logicalDisk): void {
                $query->whereIn('status', [
                    ReplicationStatus::Preparing->value,
                    ReplicationStatus::Pending->value,
                    ReplicationStatus::Processing->value,
                ])->orWhere(function ($query) use ($logicalDisk): void {
                    $currentFailed = ObjectState::query()
                        ->where('logical_disk', $logicalDisk)
                        ->whereNotNull('latest_operation_uuid')
                        ->select('latest_operation_uuid');

                    $query->where('status', ReplicationStatus::Failed->value)
                        ->whereIn('uuid', $currentFailed);
                });
            })
            ->exists();
    }

    public function pruneCompletedBefore(CarbonImmutable $cutoff, int $limit): int
    {
        if ($limit < 1) {
            return 0;
        }

        return $this->connection()->transaction(function () use ($cutoff, $limit): int {
            $uuids = ReplicationOperation::query()
                ->where('status', ReplicationStatus::Completed)
                ->where('completed_at', '<', $cutoff)
                ->whereNotIn('uuid', ObjectState::query()
                    ->where('desired_state', DesiredObjectState::Present->value)
                    ->whereNotNull('latest_operation_uuid')
                    ->select('latest_operation_uuid'))
                ->orderBy('completed_at')
                ->limit($limit)
                ->lockForUpdate()
                ->pluck('uuid');

            return ReplicationOperation::query()->whereKey($uuids)->delete();
        }, 3);
    }

    /** @param array<string, mixed> $objectMetadata */
    private function prepareMutation(
        LogicalDiskMapping $mapping,
        string $path,
        ReplicationOperationType $type,
        ?string $checksum,
        array $objectMetadata,
        CarbonImmutable $at,
    ): StorageMutation {
        $state = FailoverState::query()
            ->where('logical_disk', $mapping->logicalDisk)
            ->lockForUpdate()
            ->first();

        if (! $state instanceof FailoverState) {
            throw new InvalidLogicalDiskMappingException("Logical disk [{$mapping->logicalDisk}] is not initialized.");
        }

        $mapping->roleOf($state->active_backend);

        if ($state->preferred_backend !== $mapping->preferredBackend
            || ! AdoptionLayout::matchesNamespace($mapping->logicalDisk, $state->adopted_namespace ?? null)
            || $state->fallback_backend !== $mapping->fallbackBackend) {
            throw new InvalidLogicalDiskMappingException("Configured mapping for [{$mapping->logicalDisk}] does not match its durable state.");
        }

        if ($state->isAdopting()) {
            throw new InvalidStorageConfigurationException("Logical disk [{$mapping->logicalDisk}] cannot be mutated while adoption is in progress.");
        }

        // A write racing verification invalidates its snapshot even when the
        // resulting replication finishes before the verifier comes back.
        if (in_array($state->recovery_phase, [RecoveryPhase::Verifying, RecoveryPhase::Switching], true)) {
            $state->recovery_phase = RecoveryPhase::Recovering;
            $state->epoch++;
            $state->save();
        }

        $pathHash = hash('sha256', $path);
        ObjectState::query()->createOrFirst(
            ['logical_disk' => $mapping->logicalDisk, 'path_hash' => $pathHash],
            ['path' => $path, 'desired_state' => $this->desiredState($type)],
        );

        $object = ObjectState::query()
            ->where('logical_disk', $mapping->logicalDisk)
            ->where('path_hash', $pathHash)
            ->lockForUpdate()
            ->firstOrFail();

        if ($object->path !== $path) {
            throw new ObjectPathHashCollisionException("Path hash collision detected for [{$mapping->logicalDisk}:{$path}].");
        }

        $uuid = (string) Str::uuid();
        $generation = $object->generation + 1;
        $desiredState = $this->desiredState($type);
        $targetBackend = $mapping->oppositeOf($state->active_backend);

        $object->generation = $generation;
        $preserveTombstone = $type === ReplicationOperationType::Copy
            && $object->desired_state === DesiredObjectState::Deleted;
        $object->desired_state = $preserveTombstone ? DesiredObjectState::Deleted : $desiredState;
        $object->checksum = $preserveTombstone ? null : $checksum;
        $object->latest_operation_uuid = $uuid;
        $object->tombstoned_at = $desiredState === DesiredObjectState::Deleted
            ? $at
            : ($preserveTombstone ? $object->tombstoned_at : null);
        $object->save();

        ReplicationOperation::query()->create([
            'uuid' => $uuid,
            'storage_object_state_id' => $object->id,
            'logical_disk' => $mapping->logicalDisk,
            'path' => $path,
            'path_hash' => $pathHash,
            'generation' => $generation,
            'state_epoch' => $state->epoch,
            'operation_type' => $type,
            'target_backend' => $targetBackend,
            'status' => ReplicationStatus::Preparing,
            'checksum' => $checksum,
            'object_metadata' => $objectMetadata,
        ]);

        return new StorageMutation(
            operationUuid: $uuid,
            logicalDisk: $mapping->logicalDisk,
            path: $path,
            pathHash: $pathHash,
            generation: $generation,
            stateEpoch: $state->epoch,
            operationType: $type,
            desiredState: $desiredState,
            initialBackend: $state->active_backend,
            initialTargetBackend: $targetBackend,
            checksum: $checksum,
            objectMetadata: $objectMetadata,
        );
    }

    private function lockedOperation(string $uuid): ReplicationOperation
    {
        return ReplicationOperation::query()->lockForUpdate()->findOrFail($uuid);
    }

    private function requireLease(OperationLease $lease, CarbonImmutable $at): ReplicationOperation
    {
        $operation = $this->lockedOperation($lease->operationUuid);

        if ($operation->status !== ReplicationStatus::Processing
            || $operation->lease_token !== $lease->token
            || $operation->generation !== $lease->generation
            || $operation->lease_expires_at === null
            || $operation->lease_expires_at->lessThanOrEqualTo($at)) {
            throw new OperationLeaseLostException("Lease ownership was lost for operation [{$lease->operationUuid}].");
        }

        return $operation;
    }

    private function isCurrentOperation(ReplicationOperation $operation): bool
    {
        return ObjectState::query()
            ->whereKey($operation->storage_object_state_id)
            ->where('generation', $operation->generation)
            ->where('latest_operation_uuid', $operation->uuid)
            ->exists();
    }

    private function eligibleForClaim(ReplicationOperation $operation, CarbonImmutable $at): bool
    {
        if ($operation->status === ReplicationStatus::Pending) {
            return $operation->available_at === null || $operation->available_at->lessThanOrEqualTo($at);
        }

        return $operation->status === ReplicationStatus::Processing
            && $operation->lease_expires_at?->lessThanOrEqualTo($at) === true;
    }

    private function markSuperseded(ReplicationOperation $operation): bool
    {
        if (in_array($operation->status, [ReplicationStatus::Completed, ReplicationStatus::Cancelled, ReplicationStatus::Superseded, ReplicationStatus::Failed], true)) {
            return false;
        }

        $operation->status = ReplicationStatus::Superseded;
        $operation->dispatch_until = null;
        $operation->completed_at = CarbonImmutable::now();
        $this->clearLease($operation);
        $operation->save();

        return true;
    }

    private function clearLease(ReplicationOperation $operation): void
    {
        $operation->lease_token = null;
        $operation->lease_expires_at = null;
        $operation->processing_started_at = null;
    }

    private function desiredState(ReplicationOperationType $type): DesiredObjectState
    {
        return $type === ReplicationOperationType::Copy
            ? DesiredObjectState::Present
            : DesiredObjectState::Deleted;
    }

    private function validateMutation(string $path, ReplicationOperationType $type, ?string $checksum): void
    {
        if ($path === '') {
            throw new InvalidArgumentException('Object path cannot be empty.');
        }

        if (strlen($path) > 1024) {
            throw new InvalidArgumentException('Object path cannot exceed 1024 bytes.');
        }

        if ($type === ReplicationOperationType::Copy && preg_match('/^[a-f0-9]{64}$/', $checksum ?? '') !== 1) {
            throw new InvalidArgumentException('Copy mutations require a lowercase SHA-256 checksum.');
        }

        if ($type === ReplicationOperationType::Delete && $checksum !== null) {
            throw new InvalidArgumentException('Delete mutations cannot include a checksum.');
        }
    }

    private function lockProvider(): LockProvider
    {
        $store = config('resilient-storage.locks.store');
        $repository = $this->cache->store(is_string($store) && $store !== '' ? $store : null);

        if (! $repository instanceof CacheRepository) {
            throw new InvalidArgumentException('The configured cache repository does not support atomic locks.');
        }

        $provider = $repository->getStore();

        if (! $provider instanceof LockProvider) {
            throw new InvalidArgumentException('The configured cache repository does not support atomic locks.');
        }

        return $provider;
    }

    private function lockKey(string $logicalDisk, string $path): string
    {
        $prefix = (string) config('resilient-storage.locks.prefix', 'resilient-storage');

        return $prefix.':object:'.hash('sha256', $logicalDisk."\0".$path);
    }

    private function connection(): Connection
    {
        $connection = config('resilient-storage.database.connection');

        return $this->database->connection(is_string($connection) && $connection !== '' ? $connection : null);
    }

    private function lockWait(): int
    {
        return max(0, (int) config('resilient-storage.locks.wait_seconds', 5));
    }

    private function lockTtl(): int
    {
        $ttl = max(1, (int) config('resilient-storage.locks.ttl_seconds', 420));
        $lease = $this->leaseSeconds();
        $process = max(1, (int) config('resilient-storage.timeouts.process', 300));
        $lockWait = $this->lockWait();

        if ($process + $lockWait >= $lease || $lease >= $ttl) {
            throw new InvalidArgumentException('Storage timeouts must satisfy process timeout + object lock wait < lease timeout < object lock TTL.');
        }

        return $ttl;
    }

    private function leaseSeconds(): int
    {
        return max(1, (int) config('resilient-storage.timeouts.lease', 390));
    }

    private function preparingGrace(): int
    {
        return max(1, (int) config('resilient-storage.timeouts.preparing_grace', 600));
    }
}
