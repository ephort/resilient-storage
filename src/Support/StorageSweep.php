<?php

namespace Ephort\ResilientStorage\Support;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionVerification;
use Ephort\ResilientStorage\Adoption\ReadFailure;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Illuminate\Support\Facades\Log;
use Throwable;

final readonly class StorageSweep
{
    public function __construct(
        private ReplicationOutbox $outbox,
        private StorageJobDispatcher $jobs,
        private ReplicationExecutor $executor,
    ) {}

    public function run(CarbonImmutable $at, int $limit): StorageSweepResult
    {
        $limit = max(1, $limit);
        $replicationJobs = 0;

        $grace = max(1, (int) config('resilient-storage.timeouts.preparing_grace', 600));
        $superseded = 0;

        foreach ($this->outbox->staleUnfinishedUuids($at->subSeconds($grace), $limit) as $uuid) {
            $superseded += (int) $this->outbox->supersedeIfStale($uuid);
        }

        $cancelled = 0;

        foreach ($this->outbox->abandonedPreparingUuids($at->subSeconds($grace), $limit) as $uuid) {
            $operation = ReplicationOperation::query()->find($uuid);

            if (! $operation instanceof ReplicationOperation) {
                continue;
            }

            if ($operation->source_applied_at !== null) {
                $this->outbox->markPending($uuid, null, $at);

                continue;
            }

            $this->outbox->noteInspection($uuid, $at);
            try {
                $mapping = LogicalDiskMapping::fromConfig($operation->logical_disk);
                $backends = array_values(array_unique([
                    $mapping->oppositeOf($operation->target_backend),
                    $operation->target_backend,
                ]));
            } catch (Throwable) {
                continue;
            }
            $inspections = [];

            foreach ($backends as $backend) {
                $state = FailoverState::query()->where('logical_disk', $operation->logical_disk)->firstOrFail();
                if (ProviderRecovery::suspended($state, $backend)) {
                    continue;
                }
                try {
                    $inspections[$backend] = $this->executor->inspectObjectIdentity($backend, $operation->path);
                    if ($inspections[$backend]->unavailable) {
                        ProviderRecovery::suspend(logicalDisk: $operation->logical_disk, backend: $backend, at: CarbonImmutable::now());
                    }
                } catch (Throwable) {
                    $inspections[$backend] = ObjectIdentityResult::failure('Object identity inspection failed.');
                }
            }

            if ($operation->operation_type === ReplicationOperationType::Copy) {
                foreach ($inspections as $backend => $inspection) {
                    if (! is_string($operation->checksum)
                        || ! $inspection->matches($operation->uuid, $operation->generation, $operation->checksum)) {
                        continue;
                    }

                    if ($this->outbox->markAuthoritativeApplied($uuid, $mapping, $backend, $at)) {
                        $this->outbox->markPending($uuid, null, $at);
                    }

                    continue 2;
                }
            } else {
                foreach ($inspections as $backend => $inspection) {
                    if (! $inspection->successful || $inspection->exists) {
                        continue;
                    }

                    if ($this->outbox->markAuthoritativeApplied($uuid, $mapping, $backend, $at)) {
                        $this->outbox->markPending($uuid, null, $at);
                    }

                    continue 2;
                }
            }

            $absent = count($inspections) === count($backends)
                && collect($inspections)->every(fn (ObjectIdentityResult $inspection): bool => $inspection->successful && ! $inspection->exists);

            if ($operation->operation_type === ReplicationOperationType::Copy && $absent) {
                $cancelled += (int) $this->outbox->cancelAbandonedPreparing(
                    uuid: $uuid,
                    reason: 'Object absence was verified on both physical backends.',
                    at: $at,
                    backendAbsenceVerified: true,
                );
            }
        }

        foreach ($this->outbox->dispatchableUuids($at, $limit) as $uuid) {
            $replicationJobs += (int) $this->jobs->dispatchReplication($uuid);
        }

        $recoveries = 0;
        $states = FailoverState::query()
            ->whereIn('recovery_phase', [
                RecoveryPhase::Recovering->value,
                RecoveryPhase::Verifying->value,
                RecoveryPhase::Switching->value,
            ])
            ->orderBy('logical_disk')
            ->limit($limit)
            ->get(['logical_disk', 'epoch']);

        foreach ($states as $state) {
            if (app(StorageStateManager::class)->readyForVerification($state->logical_disk, $state->epoch)
                && ! $this->outbox->hasUnfinishedWork($state->logical_disk)) {
                $recoveries += (int) $this->jobs->dispatchRecoveryFinalization($state->logical_disk, $state->epoch);
            }
        }

        $states = FailoverState::query()->useWritePdo()->get();
        $this->reportDelays($at, $states);
        $remaining = min($limit, AdoptionCoordinator::MAX_TRANSFERS);
        foreach ($states as $state) {
            if (($state->adoption_uuid ?? null) === null) {
                continue;
            }
            try {
                $coordinator = app(AdoptionCoordinator::class);
                $coordinator->reconcile($state->logical_disk, $state->adoption_uuid);
                try {
                    $coordinator->discover($state->logical_disk, $state->adoption_uuid);
                } catch (ReadFailure) {
                    // Already checkpointed items can still drain if the run and providers allow it.
                    Log::warning('Adoption listing interrupted; checkpoint retained.', ['disk' => $state->logical_disk]);
                }
                if (app(AdoptionVerification::class)->advance($state->logical_disk, $state->adoption_uuid)) {
                    continue;
                }
                while ($remaining > 0 && $this->jobs->dispatchAdoption($state->logical_disk, $state->adoption_uuid, $coordinator)) {
                    $remaining--;
                }
            } catch (Throwable) {
                Log::warning('Adoption sweep interrupted; checkpoint retained.', ['disk' => $state->logical_disk]);
            }
        }

        return new StorageSweepResult(
            replicationJobsDispatched: $replicationJobs,
            staleOperationsSuperseded: $superseded,
            abandonedOperationsCancelled: $cancelled,
            recoveryJobsDispatched: $recoveries,
        );
    }

    /** @param iterable<FailoverState> $states */
    private function reportDelays(CarbonImmutable $at, iterable $states): void
    {
        $settings = RecoverySettings::validated();
        $stale = $at->subSeconds($settings['max_probe_gap_seconds']);
        $prolonged = $at->subSeconds($settings['failback_stable_seconds']);
        $pending = ReplicationOperation::query()->where('status', ReplicationStatus::Pending)
            ->groupBy('logical_disk')->toBase()
            ->selectRaw('logical_disk, COUNT(*) AS total, MIN(created_at) AS oldest')->get()->keyBy('logical_disk');

        foreach ($states as $state) {
            $sample = $pending->get($state->logical_disk);
            $count = (int) ($sample->total ?? 0);
            $issues = [];
            foreach (BackendRole::cases() as $role) {
                $last = $state->getAttribute($role->value.'_last_probe_at') ?? $state->getAttribute('created_at');
                $since = $state->getAttribute($role->value.'_suspended_at');
                if ($last?->isBefore($stale)) {
                    $issues[] = $role->value.': stale monitoring';
                }
                if ($since?->lessThanOrEqualTo($prolonged)) {
                    $issues[] = $role->value.': prolonged suspension';
                }
            }
            if ($sample && CarbonImmutable::parse($sample->oldest)->lessThanOrEqualTo($prolonged)) {
                $issues[] = 'old pending work';
            }
            if ($count > $state->last_pending_count && ($state->last_pending_count > 0 || $issues !== [])) {
                $issues[] = 'growing backlog';
            }
            if ($count !== $state->last_pending_count) {
                $state->last_pending_count = $count;
                $state->save();
            }
            if ($issues !== []) {
                Log::warning('Resilient storage replication delayed', [
                    'disk' => $state->logical_disk, 'issues' => $issues,
                    'pending' => $count, 'oldest_pending_at' => $sample->oldest ?? null,
                ]);
            }
        }
    }
}
