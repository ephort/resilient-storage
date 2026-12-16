<?php

namespace Ephort\ResilientStorage\State;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Support\RecoverySettings;

final class ProviderRecovery
{
    private static function role(FailoverState $state, string $backend): BackendRole
    {
        return match ($backend) {
            $state->preferred_backend => BackendRole::Preferred,
            $state->fallback_backend => BackendRole::Fallback,
            default => throw new InvalidLogicalDiskMappingException("Backend does not belong to [{$state->logical_disk}]."),
        };
    }

    public static function suspended(FailoverState $state, string $backend): bool
    {
        $prefix = self::role($state, $backend)->value;

        return $state->{"{$prefix}_suspended"}
            || ($state->{"{$prefix}_catch_up_limit"} !== null
                && ! self::stable(state: $state, role: self::role($state, $backend), at: CarbonImmutable::now()));
    }

    public static function suspend(string $logicalDisk, string $backend, CarbonImmutable $at): void
    {
        (new FailoverState)->getConnection()->transaction(function () use ($logicalDisk, $backend, $at): void {
            $state = FailoverState::query()->where('logical_disk', $logicalDisk)->lockForUpdate()->firstOrFail();
            $role = self::role($state, $backend);
            if ($state->{$role->value.'_last_outage_at'}?->greaterThanOrEqualTo($at)
                || $state->{$role->value.'_last_probe_at'}?->isAfter($at)) {
                return;
            }

            self::outage(state: $state, role: $role, at: $at);
            $state->save();
        }, 3);
    }

    public static function limit(FailoverState $state, string $backend): int
    {
        $limit = $state->{self::role($state, $backend)->value.'_catch_up_limit'};

        return $limit === null ? PHP_INT_MAX : min($limit, self::ceiling());
    }

    /** @param list<string> $dependencies */
    public static function throttled(string $disk, array $dependencies, CarbonImmutable $at): bool
    {
        return (new FailoverState)->getConnection()->transaction(function () use ($disk, $dependencies, $at): bool {
            $state = FailoverState::query()->where('logical_disk', $disk)->lockForUpdate()->firstOrFail();
            $threshold = max(1, (int) config('resilient-storage.health.throttle_failure_threshold', 3));
            $waiting = false;
            foreach ($dependencies as $backend) {
                $role = self::role($state, $backend);
                $counter = $role->value.'_transfer_throttles';
                $state->{$counter}++;
                if ($state->{$counter} >= $threshold) {
                    self::outage(state: $state, role: $role, at: $at);
                    $waiting = true;
                }
            }
            $state->save();

            return $waiting;
        }, 3);
    }

    /** Called under the same row lock as the successful transfer's completion. */
    public static function completed(FailoverState $state, string $backend): void
    {
        $prefix = self::role($state, $backend)->value;
        if ($state->{"{$prefix}_transfer_throttles"} > 0) {
            $state->{"{$prefix}_transfer_throttles"} = 0;
            $state->save();
        }
        if ($state->{"{$prefix}_suspended"} || $state->{"{$prefix}_catch_up_limit"} === null) {
            return;
        }

        if (! self::hasBacklog($state, $backend)) {
            self::drained($state, $prefix);
        } elseif (self::limit($state, $backend) < self::ceiling() && $state->{"{$prefix}_batch_completed_at"} === null) {
            $state->{"{$prefix}_batch_successes"}++;
            if ($state->{"{$prefix}_batch_successes"} >= self::limit($state, $backend)) {
                $state->{"{$prefix}_batch_completed_at"} = CarbonImmutable::now();
            }
        }
        $state->save();
    }

    private static function hasBacklog(FailoverState $state, string $backend): bool
    {
        if ($state->isAdopting()) {
            return true;
        }

        return ReplicationOperation::query()
            ->where('logical_disk', $state->logical_disk)
            ->whereIn('status', [
                ReplicationStatus::Preparing->value,
                ReplicationStatus::Pending->value,
                ReplicationStatus::Processing->value,
            ])
            ->where(fn ($query) => $query->where('source_backend', $backend)->orWhere('target_backend', $backend))
            ->whereIn('uuid', ObjectState::query()->where('logical_disk', $state->logical_disk)->select('latest_operation_uuid'))
            ->exists();
    }

    private static function drained(FailoverState $state, string $prefix): void
    {
        $state->{"{$prefix}_catch_up_limit"} = null;
        $state->{"{$prefix}_batch_successes"} = 0;
        $state->{"{$prefix}_batch_completed_at"} = null;
    }

    public static function reset(FailoverState $state, BackendRole $role): void
    {
        $prefix = $role->value;
        $state->{"{$prefix}_stable_since"} = null;
        $state->{"{$prefix}_probe_successes"} = 0;
        $state->{"{$prefix}_batch_successes"} = 0;
        $state->{"{$prefix}_batch_completed_at"} = null;

        if ($state->{"{$prefix}_catch_up_limit"} !== null) {
            $state->{"{$prefix}_catch_up_limit"} = 1;
            $state->{"{$prefix}_suspended"} = true;
            $state->{"{$prefix}_suspended_at"} ??= CarbonImmutable::now();
        }

        // A verification from a previous uninterrupted window must never be reused.
        if (($role === BackendRole::Preferred || $state->fallback_suspended || isset($state->adopted_namespace))
            && in_array($state->recovery_phase, [RecoveryPhase::Recovering, RecoveryPhase::Verifying, RecoveryPhase::Switching], true)) {
            $state->recovery_phase = RecoveryPhase::Idle;
            $state->recovery_started_at = null;
            $state->epoch++;
        }
    }

    public static function outage(FailoverState $state, BackendRole $role, CarbonImmutable $at): void
    {
        $prefix = $role->value;
        $state->{"{$prefix}_suspended"} = true;
        $state->{"{$prefix}_suspended_at"} ??= $at;
        $state->{"{$prefix}_last_outage_at"} = $at;
        $state->{"{$prefix}_transfer_throttles"} = 0;
        $state->{"{$prefix}_catch_up_limit"} = 1;
        self::reset($state, $role);
    }

    public static function successfulProbe(
        FailoverState $state,
        BackendRole $role,
        CarbonImmutable $started,
        CarbonImmutable $at,
    ): void {
        $prefix = $role->value;
        $last = $state->{"{$prefix}_last_probe_at"};
        if ($last === null || $last->addSeconds(self::maxGap())->isBefore($at)) {
            self::reset($state, $role);
        }

        $state->{"{$prefix}_last_probe_at"} = $at;
        $state->{"{$prefix}_stable_since"} ??= $at;
        $state->{"{$prefix}_probe_successes"}++;
        if (! self::stable(state: $state, role: $role, at: $at)) {
            return;
        }

        $state->{"{$prefix}_suspended"} = false;
        $state->{"{$prefix}_suspended_at"} = null;
        if ($state->{"{$prefix}_catch_up_limit"} === null) {
            return;
        }

        $backend = $state->{"{$prefix}_backend"};
        if ($backend === null || ! self::hasBacklog($state, $backend)) {
            self::drained($state, $prefix);

            return;
        }

        $batch = $state->{"{$prefix}_batch_completed_at"};
        if ($batch !== null && $batch->isBefore($started)) {
            $state->{"{$prefix}_catch_up_limit"} = min(self::ceiling(), 2 * $state->{"{$prefix}_catch_up_limit"});
            $state->{"{$prefix}_batch_successes"} = 0;
            $state->{"{$prefix}_batch_completed_at"} = null;
        }
    }

    public static function stable(
        FailoverState $state,
        BackendRole $role,
        CarbonImmutable $at,
        bool $failback = false,
    ): bool {
        $prefix = $role->value;
        $since = $state->{"{$prefix}_stable_since"};
        $last = $state->{"{$prefix}_last_probe_at"};
        $settings = RecoverySettings::validated();
        $window = $settings['minimum_stable_seconds'];
        if ($failback) {
            $window = max($window, $settings['failback_stable_seconds']);
        }

        return $since !== null && $last !== null
            && $state->{"{$prefix}_probe_successes"} >= $settings['recovery_threshold']
            && $since->addSeconds($window)->lessThanOrEqualTo($last)
            && $last->lessThanOrEqualTo($at)
            && $last->addSeconds($settings['max_probe_gap_seconds'])->greaterThanOrEqualTo($at);
    }

    public static function maxGap(): int
    {
        return RecoverySettings::validated()['max_probe_gap_seconds'];
    }

    private static function ceiling(): int
    {
        return RecoverySettings::validated()['catch_up_concurrency'];
    }
}
