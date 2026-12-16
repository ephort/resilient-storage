<?php

namespace Ephort\ResilientStorage\Adoption;

use Carbon\CarbonImmutable;
use Closure;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMutationLock;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Ephort\ResilientStorage\Support\ReservedStoragePath;
use Illuminate\Cache\Lock;
use Illuminate\Support\Str;
use RuntimeException;

/** @internal Run ownership lives on the locked disk row, including while paused. */
final readonly class AdoptionCoordinator
{
    private const MAX_ITEMS = 1000;

    public const MAX_TRANSFERS = 4;

    public const MAX_BYTES = 5 * 1024 * 1024 * 1024;

    public function __construct(
        private LogicalDiskMutationLock $locks,
        private ReplicationOutbox $outbox,
        private RcloneConfigurationFactory $remotes,
        private PhysicalDiskFactory $disks,
    ) {}

    public function start(string $disk, int $expectedEpoch, ?string $expectedFingerprint = null): Adoption
    {
        $layout = new AdoptionLayout($disk, $this->remotes);
        if ($expectedFingerprint !== null && $layout->fingerprint !== $expectedFingerprint) {
            throw new RuntimeException('Adoption mapping changed before start.');
        }
        if (! $layout->writesEnabled) {
            throw new RuntimeException('Both adoption write policies must be explicitly enabled.');
        }
        $layout->assertExclusive();

        return $this->locks->run($disk, function (Lock $lock) use ($disk, $layout, $expectedEpoch): Adoption {
            return (new FailoverState)->getConnection()->transaction(function () use ($disk, $layout, $expectedEpoch, $lock): Adoption {
                $state = $this->lockDisk($layout);
                if ($state->isAdopting() || $state->epoch !== $expectedEpoch || $this->suspended($state)
                    || (isset($state->adopted_namespace) && $state->adopted_namespace !== $layout->namespaceFingerprint)
                    || $this->outbox->hasUnfinishedWork($disk)) {
                    throw new RuntimeException('Disk is not ready to start adoption.');
                }
                $state->epoch++;
                $run = Adoption::create([
                    'uuid' => Str::uuid()->toString(), 'logical_disk' => $disk, 'status' => 'running',
                    'epoch' => $state->epoch, 'fingerprint' => $layout->fingerprint,
                ]);
                $state->adoption_uuid = $run->uuid;
                $state->fallback_ready = false;
                $state->last_verified_at = $state->last_verified_epoch = null;
                $state->save();
                $this->locks->assertOwned($lock, $disk);

                return $run;
            }, 3);
        });
    }

    public function setPaused(string $disk, string $uuid, bool $paused, ?int $expectedRevision = null): void
    {
        $layout = new AdoptionLayout($disk, $this->remotes);
        (new FailoverState)->getConnection()->transaction(function () use ($layout, $uuid, $paused, $expectedRevision): void {
            $run = $this->lockRun($this->lockDisk($layout), $layout, $uuid);
            if (! in_array($run->status, ['running', 'paused', 'verifying'], true)
                || ($expectedRevision !== null && $run->revision !== $expectedRevision)
                || (! $paused && $run->status !== 'paused')) {
                throw new RuntimeException('Adoption cannot change phase.');
            }
            $run->status = $paused ? 'paused' : ($run->verification_started_at === null ? 'running' : 'verifying');
            if ($paused) {
                if ($run->verification_started_at !== null) {
                    AdoptionVerification::reset($run);
                }
                // Invalidate queued and in-flight read-only inspections, even across a fast resume.
                AdoptionItem::query()->where('adoption_uuid', $uuid)->where('status', 'processing')
                    ->whereNull('operation_uuid')->update(['status' => 'pending', 'lease_token' => null, 'lease_expires_at' => null]);
            }
            $run->revision++;
            $run->save();
        }, 3);
    }

    /** Recheck failed work without changing a pinned identity, generation or retry history. */
    public function retryFailed(string $disk, string $uuid, ?int $expectedRevision = null): void
    {
        $layout = new AdoptionLayout($disk, $this->remotes);
        (new FailoverState)->getConnection()->transaction(function () use ($layout, $uuid, $expectedRevision): void {
            $state = $this->lockDisk($layout);
            $run = $this->lockRun($state, $layout, $uuid);
            if ($run->status !== 'blocked' || ! $layout->writesEnabled || $this->suspended($state)
                || ($expectedRevision !== null && $run->revision !== $expectedRevision)) {
                throw new RuntimeException('Adoption is not eligible for retry.');
            }
            $reason = $run->blocked_reason;
            $run->status = 'running';
            $run->blocked_reason = null;
            $run->revision++;
            if ($run->verification_started_at !== null && in_array($reason, ['verification_failed', 'inspection_failed', 'conflicting_object'], true)) {
                AdoptionVerification::reset($run);
                $run->save();

                return;
            }
            $run->save();
            if (in_array($reason, ['listing_failed', 'unsupported_object'], true)) {
                // Discovery never advanced beyond the failed boundary.
                return;
            }
            $items = AdoptionItem::query()->where('adoption_uuid', $uuid)->where('status', 'failed')
                ->limit(self::MAX_TRANSFERS)->lockForUpdate()->get();
            if ($items->isEmpty()) {
                throw new RuntimeException('No failed adoption work to retry.');
            }
            foreach ($items as $item) {
                if ($item->target_etag !== null || $item->lease_token !== null) {
                    throw new RuntimeException('Invalid failed adoption reservation.');
                }
                if ($reason === 'replication_failed') {
                    $operation = ReplicationOperation::query()->lockForUpdate()->find($item->operation_uuid);
                    $item->status = 'replicating';
                    if ($operation === null || $operation->status !== ReplicationStatus::Failed
                        || ! AdoptionReplication::allowed($state, $operation) || ! AdoptionReplication::linked($item, $operation, $run)) {
                        throw new RuntimeException('Failed adoption copy is no longer current.');
                    }
                    $operation->status = ReplicationStatus::Pending;
                    $operation->available_at = CarbonImmutable::now();
                    $operation->dispatch_until = null;
                    $operation->save();
                } elseif ($reason === 'preparation_failed' && $item->operation_uuid !== null) {
                    $item->status = 'inspected';
                } elseif ($item->operation_uuid === null && in_array($reason, ['inspection_failed', 'unsupported_metadata', 'conflicting_object'], true)) {
                    $item->status = 'pending';
                } else {
                    throw new RuntimeException('Invalid failed adoption intent.');
                }
                $item->save();
            }
        }, 3);
    }

    /** One request outside the transaction. Concurrent sweeps may read but only one can commit a page. */
    public function discover(string $disk, string $uuid): void
    {
        $snapshot = Adoption::query()->useWritePdo()->where('logical_disk', $disk)->findOrFail($uuid);
        if ($snapshot->status !== 'running' || $snapshot->discovery_complete
            || $snapshot->discovered_bytes - $snapshot->completed_bytes >= self::MAX_BYTES) {
            return;
        }
        $limit = min(500, self::MAX_ITEMS - ($snapshot->discovered_count - $snapshot->completed_count));
        if ($limit < 1) {
            return;
        }
        $layout = new AdoptionLayout($disk, $this->remotes);
        $state = FailoverState::query()->useWritePdo()->where('logical_disk', $disk)->firstOrFail();
        $this->assertOwner($state, $layout, $snapshot);
        if ($this->suspended($state)) {
            return;
        }
        $source = $layout->source;
        $reader = S3BucketReader::forRemote($source, $this->disks);
        $started = CarbonImmutable::now();
        try {
            $page = $reader->page($snapshot->cursor, $limit);
        } catch (ReadFailure $failure) {
            $state->getConnection()->transaction(function () use ($layout, $uuid, $snapshot, $failure, $started): void {
                $state = $this->lockDisk($layout);
                $run = $this->lockRun($state, $layout, $uuid);
                if ($run->revision !== $snapshot->revision || $run->status !== 'running') {
                    return;
                }
                if ($failure->cause === ProviderFailure::Unavailable) {
                    ProviderRecovery::suspend($run->logical_disk, $layout->source->disk, $started);
                } elseif ($failure->cause === ProviderFailure::Throttled) {
                    ProviderRecovery::throttled($run->logical_disk, [$layout->source->disk], $started);
                } elseif (in_array($failure->cause, [ProviderFailure::Permanent, ProviderFailure::MissingObject], true)) {
                    $run->status = 'blocked';
                    $run->blocked_reason = 'listing_failed';
                    $run->revision++;
                    $run->save();
                }
            }, 3);

            throw $failure;
        }

        $state->getConnection()->transaction(function () use ($layout, $uuid, $snapshot, $page): void {
            $state = $this->lockDisk($layout);
            $run = $this->lockRun($state, $layout, $uuid);
            if ($run->revision !== $snapshot->revision || $run->status !== 'running' || $this->suspended($state)) {
                return;
            }
            $rows = [];
            $now = now();
            foreach ($page as ['path' => $path, 'object' => $object]) {
                if (ReservedStoragePath::contains($path)) {
                    $run->cursor = $path;

                    continue;
                }
                if (! $layout->accepts($path, $object) || $object->size > self::MAX_BYTES) {
                    $run->status = 'blocked';
                    $run->blocked_reason = 'unsupported_object';
                    break;
                }
                if ($run->discovered_bytes - $run->completed_bytes + $object->size > self::MAX_BYTES) {
                    break;
                }
                $rows[] = ['adoption_uuid' => $uuid, 'path' => $path, 'path_hash' => hash('sha256', $path),
                    'size' => $object->size, 'etag' => $object->etag, 'created_at' => $now, 'updated_at' => $now];
                $run->cursor = $path;
                $run->discovered_count++;
                $run->discovered_bytes += $object->size;
            }
            if ($rows !== []) {
                AdoptionItem::query()->insert($rows);
            }
            $run->discovery_complete = $page === [];
            $run->revision++;
            $run->save();
        }, 3);
    }

    /** A crash after outbox completion leaves the item here until the next sweep. */
    public function reconcile(string $disk, string $uuid): void
    {
        $layout = new AdoptionLayout($disk, $this->remotes);
        (new FailoverState)->getConnection()->transaction(function () use ($layout, $uuid): void {
            $state = $this->lockDisk($layout);
            $run = $this->lockRun($state, $layout, $uuid);
            if ($run->status !== 'running') {
                return;
            }
            $items = AdoptionItem::query()->where('adoption_uuid', $uuid)->where('status', 'replicating')
                ->limit(self::MAX_TRANSFERS)->lockForUpdate()->get();
            $failed = false;
            foreach ($items as $item) {
                $operation = ReplicationOperation::query()->lockForUpdate()->find($item->operation_uuid);
                if ($operation === null || ! AdoptionReplication::linked($item, $operation, $run)
                    || ! AdoptionReplication::allowed($state, $operation)
                    || ! in_array($operation->status, [ReplicationStatus::Pending, ReplicationStatus::Processing, ReplicationStatus::Completed], true)) {
                    $item->update(['status' => 'failed']);
                    $failed = true;

                    continue;
                }
                if ($operation->status === ReplicationStatus::Completed) {
                    $run->completed_count++;
                    $run->completed_bytes += $item->size;
                    $item->delete();
                }
            }
            if ($failed) {
                $run->status = 'blocked';
                $run->blocked_reason = 'replication_failed';
                $run->revision++;
            }
            if ($run->isDirty()) {
                $run->save();
            }
        }, 3);
    }

    /** Reserve work for delivery. Lost deliveries become eligible again after lease expiry. */
    public function claim(string $disk, string $uuid): ?AdoptionItem
    {
        $layout = new AdoptionLayout($disk, $this->remotes);

        return (new FailoverState)->getConnection()->transaction(function () use ($layout, $uuid): ?AdoptionItem {
            $state = $this->lockDisk($layout);
            $run = $this->lockRun($state, $layout, $uuid);
            if (! in_array($run->status, ['running', 'verifying'], true) || $this->suspended($state)) {
                return null;
            }
            $limit = min(self::MAX_TRANSFERS, ProviderRecovery::limit($state, $layout->source->disk),
                ProviderRecovery::limit($state, $layout->target->disk));
            $now = CarbonImmutable::now();
            $timestamp = $now->format('Y-m-d H:i:s.u');
            $items = AdoptionItem::query()->where('adoption_uuid', $uuid);
            $busy = (clone $items)->where(function ($query) use ($timestamp): void {
                $query->where('status', 'replicating')->orWhere(fn ($q) => $q->where('status', 'processing')
                    ->where('lease_expires_at', '>', $timestamp));
            })->count();
            if ($busy >= $limit) {
                return null;
            }
            $item = $items->where(function ($query) use ($timestamp, $layout): void {
                $query->where('status', 'pending')->orWhere(fn ($q) => $q->where('status', 'processing')
                    ->where('lease_expires_at', '<=', $timestamp));
                if ($layout->writesEnabled) {
                    $query->orWhere('status', 'inspected');
                }
            })->orderBy('id')->lockForUpdate()->first();
            if ($item !== null) {
                $item->status = 'processing';
                $item->lease_token = Str::uuid()->toString();
                $item->lease_expires_at = $now->addSeconds(max(1, (int) config('resilient-storage.timeouts.lease', 390)));
                $item->save();
            }

            return $item;
        }, 3);
    }

    /**
     * Consume a delivery token once. Only the replacement token may publish evidence.
     * Remote reads must happen after this transaction commits.
     *
     * @return array{AdoptionLayout, AdoptionItem}|null
     */
    public function beginInspection(int $id, string $token): ?array
    {
        $candidate = AdoptionItem::query()->useWritePdo()->find($id);
        if ($candidate === null || $candidate->lease_token !== $token) {
            return null;
        }
        $run = Adoption::query()->useWritePdo()->find($candidate->adoption_uuid);
        if ($run === null) {
            return null;
        }
        $layout = new AdoptionLayout($run->logical_disk, $this->remotes);

        return $this->withInspection($layout, $candidate, function (AdoptionItem $item) use ($layout): array {
            $item->lease_token = Str::uuid()->toString();
            $item->lease_expires_at = CarbonImmutable::now()->addSeconds(max(1, (int) config('resilient-storage.timeouts.lease', 390)));
            $item->save();

            return [$layout, $item];
        });
    }

    /**
     * @template T
     *
     * @param  Closure(AdoptionItem, Adoption, FailoverState): T  $callback
     * @return T|null
     */
    public function withInspection(AdoptionLayout $layout, AdoptionItem $lease, Closure $callback): mixed
    {
        return (new FailoverState)->getConnection()->transaction(function () use ($layout, $lease, $callback) {
            $state = $this->lockDisk($layout);
            if ($state->adoption_uuid !== $lease->adoption_uuid) {
                return null;
            }
            $run = $this->lockRun($state, $layout, $lease->adoption_uuid);
            $item = AdoptionItem::query()->lockForUpdate()->find($lease->id);
            if ($item === null || $item->adoption_uuid !== $run->uuid || $item->status !== 'processing'
                || $item->operation_uuid !== $lease->operation_uuid || $item->lease_token === null || $item->lease_token !== $lease->lease_token
                || $item->attributes_hash !== $lease->attributes_hash || $item->checksum !== $lease->checksum
                || $item->lease_expires_at === null || ! $item->lease_expires_at->isFuture()
                || $item->path !== $lease->path || $item->size !== $lease->size || $item->etag !== $lease->etag
                || $item->path_hash !== hash('sha256', $item->path) || $item->target_etag !== $lease->target_etag
                || $run->status !== ($item->target_etag === null ? 'running' : 'verifying')
                || ($item->target_etag !== null && $item->operation_uuid !== null)) {
                return null;
            }
            if ($this->suspended($state)) {
                $item->update(['status' => $item->operation_uuid === null ? 'pending' : 'inspected',
                    'lease_token' => null, 'lease_expires_at' => null]);

                return null;
            }

            return $callback($item, $run, $state);
        }, 3);
    }

    /** @param Closure(FailoverState, Adoption): void $callback */
    public function withRun(AdoptionLayout $layout, string $uuid, Closure $callback): void
    {
        (new FailoverState)->getConnection()->transaction(function () use ($layout, $uuid, $callback): void {
            $state = $this->lockDisk($layout);
            $run = $this->lockRun($state, $layout, $uuid);
            if (! $this->suspended($state)) {
                $callback($state, $run);
            }
        }, 3);
    }

    private function lockDisk(AdoptionLayout $layout): FailoverState
    {
        $mapping = $layout->mapping;
        $state = FailoverState::query()->where('logical_disk', $mapping->logicalDisk)->lockForUpdate()->firstOrFail();
        if ($state->logical_disk !== $mapping->logicalDisk || $state->preferred_backend !== $mapping->preferredBackend
            || $state->fallback_backend !== $mapping->fallbackBackend || $state->active_backend !== $mapping->preferredBackend
            || $state->recovery_phase !== RecoveryPhase::Idle) {
            throw new RuntimeException('Disk routing does not allow adoption.');
        }

        return $state;
    }

    private function lockRun(FailoverState $state, AdoptionLayout $layout, string $uuid): Adoption
    {
        $run = Adoption::query()->lockForUpdate()->findOrFail($uuid);
        $this->assertOwner($state, $layout, $run);
        if ((new AdoptionLayout($state->logical_disk, $this->remotes))->fingerprint !== $layout->fingerprint) {
            throw new RuntimeException('Adoption mapping changed during processing.');
        }

        return $run;
    }

    private function assertOwner(FailoverState $state, AdoptionLayout $layout, Adoption $run): void
    {
        $layout->assertExclusive();
        if ($state->adoption_uuid !== $run->uuid || $state->epoch !== $run->epoch || $state->fallback_ready
            || $state->logical_disk !== $run->logical_disk || $layout->fingerprint !== $run->fingerprint) {
            throw new RuntimeException('Adoption ownership or mapping changed.');
        }
    }

    private function suspended(FailoverState $state): bool
    {
        return $state->fallback_backend === null || ProviderRecovery::suspended($state, $state->preferred_backend)
            || ProviderRecovery::suspended($state, $state->fallback_backend);
    }
}
