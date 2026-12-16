<?php

namespace Ephort\ResilientStorage\State;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\AdoptionReplication;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Illuminate\Database\Eloquent\Builder;

/** The disk row serializes reservations and claims, never remote I/O. */
final class ReplicationAdmission
{
    public static function blocked(FailoverState $state, ReplicationOperation $operation): bool
    {
        return (($state->isAdopting() || isset($operation->adoption_uuid)) && ! AdoptionReplication::allowed($state, $operation))
            || ! AdoptionLayout::matchesNamespace($state->logical_disk, $state->adopted_namespace ?? null)
            || ProviderRecovery::suspended($state, $operation->target_backend)
            || ($operation->source_backend !== null && ProviderRecovery::suspended($state, $operation->source_backend));
    }

    public static function capacity(FailoverState $state, ReplicationOperation $operation, CarbonImmutable $at, bool $includeDispatched): bool
    {
        foreach (array_filter([$operation->target_backend, $operation->source_backend]) as $backend) {
            if (self::slots($state, $backend, $at, $includeDispatched) < 1) {
                return false;
            }
        }

        return true;
    }

    public static function deliveryLimit(): int
    {
        return max(1, (int) config('resilient-storage.queue.sweep_batch_size', 100));
    }

    private static function slots(FailoverState $state, string $backend, CarbonImmutable $at, bool $includeDispatched): int
    {
        $limit = ProviderRecovery::limit($state, $backend);
        if ($includeDispatched) {
            $limit = min($limit, self::deliveryLimit());
        }
        if ($limit === PHP_INT_MAX) {
            return $limit;
        }

        $timestamp = $at->format('Y-m-d H:i:s.u');
        $busy = ReplicationOperation::query()->useWritePdo()
            ->where('logical_disk', $state->logical_disk)
            ->where(fn ($q) => $q->where('target_backend', $backend)->orWhere('source_backend', $backend))
            ->where(function ($q) use ($timestamp, $includeDispatched): void {
                $q->where(fn ($active) => $active->where('status', ReplicationStatus::Processing->value)
                    ->where('lease_expires_at', '>', $timestamp));
                if ($includeDispatched) {
                    $q->orWhere('dispatch_until', '>', $timestamp);
                }
            })->count();

        return max(0, $limit - $busy);
    }

    /** @return Builder<ReplicationOperation> */
    private static function due(CarbonImmutable $now): Builder
    {
        $at = $now->format('Y-m-d H:i:s.u');

        return ReplicationOperation::query()->useWritePdo()
            ->where(fn ($q) => $q->whereNull('dispatch_until')->orWhere('dispatch_until', '<=', $at))
            ->where(function ($q) use ($at): void {
                $q->where(fn ($pending) => $pending->where('status', ReplicationStatus::Pending->value)
                    ->where(fn ($time) => $time->whereNull('available_at')->orWhere('available_at', '<=', $at)))
                    ->orWhere(fn ($expired) => $expired->where('status', ReplicationStatus::Processing->value)
                        ->where('lease_expires_at', '<=', $at));
            });
    }

    /** @return list<string> */
    public static function candidates(CarbonImmutable $at, int $limit): array
    {
        $batches = [];
        foreach (FailoverState::query()->useWritePdo()->orderBy('last_dispatch_at')->orderBy('id')->get() as $state) {
            if (! AdoptionLayout::matchesNamespace($state->logical_disk, $state->adopted_namespace ?? null)) {
                continue;
            }
            $query = self::due($at)->where('logical_disk', $state->logical_disk);
            $slots = [];
            foreach (array_filter([$state->preferred_backend, $state->fallback_backend]) as $backend) {
                $slots[$backend] = ProviderRecovery::suspended($state, $backend)
                    ? 0 : self::slots(state: $state, backend: $backend, at: $at, includeDispatched: true);
                if ($slots[$backend] === 0) {
                    $query->where('target_backend', '!=', $backend)
                        ->where(fn ($q) => $q->whereNull('source_backend')->orWhere('source_backend', '!=', $backend));
                }
            }
            $batch = [];
            $columns = ['uuid', 'source_backend', 'target_backend'];
            if ($state->isAdopting()) {
                $query->where('adoption_uuid', $state->adoption_uuid);
                array_push($columns, 'adoption_uuid', 'logical_disk', 'state_epoch', 'operation_type', 'generation');
            }
            $operations = $query->orderByRaw('COALESCE(available_at, lease_expires_at, created_at)')
                ->orderBy('uuid')->limit(min($limit, array_sum($slots)))->get($columns);
            foreach ($operations as $operation) {
                // Ineligible runs must not reserve the last Redis delivery slot.
                if ($state->isAdopting() && ! AdoptionReplication::allowed($state, $operation)) {
                    continue;
                }
                $dependencies = array_filter([$operation->target_backend, $operation->source_backend]);
                if (in_array(0, array_intersect_key($slots, array_flip($dependencies)), true)) {
                    continue;
                }
                foreach ($dependencies as $backend) {
                    if (isset($slots[$backend])) {
                        $slots[$backend]--;
                    }
                }
                $batch[] = $operation->uuid;
            }
            $batches[] = $batch;
        }

        // Interleave disks. Persist the last reservation time so even a one-slot sweep rotates.
        $uuids = [];
        for ($i = 0; count($uuids) < $limit; $i++) {
            $round = array_column($batches, $i);
            if ($round === []) {
                break;
            }
            array_push($uuids, ...$round);
        }

        return array_slice($uuids, 0, $limit);
    }

    public static function reservationExpiry(CarbonImmutable $at): CarbonImmutable
    {
        return $at->addSeconds(max(60, (int) config('resilient-storage.timeouts.lease', 390)));
    }

    public static function reserve(string $uuid, CarbonImmutable $at): bool
    {
        $disk = ReplicationOperation::query()->useWritePdo()->whereKey($uuid)->value('logical_disk');
        if (! is_string($disk)) {
            return false;
        }

        return (new FailoverState)->getConnection()->transaction(function () use ($uuid, $disk, $at): bool {
            $state = FailoverState::query()->where('logical_disk', $disk)->lockForUpdate()->firstOrFail();
            $operation = self::due($at)->lockForUpdate()->find($uuid);
            if (! $operation || self::blocked($state, $operation)
                || ! self::capacity(state: $state, operation: $operation, at: $at, includeDispatched: true)) {
                return false;
            }

            $operation->dispatch_until = self::reservationExpiry($at);
            $operation->save();
            $state->last_dispatch_at = $at->format('Y-m-d H:i:s.u');
            $state->save();

            return true;
        }, 3);
    }
}
