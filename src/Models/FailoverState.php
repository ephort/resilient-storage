<?php

namespace Ephort\ResilientStorage\Models;

use Carbon\CarbonImmutable;
use Carbon\CarbonInterface;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Illuminate\Database\Eloquent\Model;

/**
 * @property int $id
 * @property string $logical_disk
 * @property string $preferred_backend
 * @property string|null $fallback_backend
 * @property string $active_backend
 * @property RecoveryPhase $recovery_phase
 * @property CarbonInterface|null $recovery_started_at
 * @property int $epoch
 * @property bool $fallback_ready
 * @property string|null $adoption_uuid
 * @property string|null $adopted_namespace
 * @property array{epoch:int,primary:?string,fallback:?string,count:int,complete:bool}|null $recovery_checkpoint
 * @property CarbonInterface|null $preferred_last_success_at
 * @property CarbonInterface|null $preferred_last_failure_at
 * @property int $preferred_consecutive_successes
 * @property int $preferred_consecutive_failures
 * @property CarbonInterface|null $preferred_circuit_open_until
 * @property CarbonInterface|null $fallback_last_success_at
 * @property CarbonInterface|null $fallback_last_failure_at
 * @property int $fallback_consecutive_successes
 * @property int $fallback_consecutive_failures
 * @property CarbonInterface|null $fallback_circuit_open_until
 * @property int|null $last_verified_epoch
 * @property CarbonInterface|null $last_verified_at
 * @property string|null $last_dispatch_at
 * @property int $last_pending_count
 * @property int $preferred_transfer_throttles
 * @property int $fallback_transfer_throttles
 * @property CarbonImmutable|null $preferred_last_outage_at
 * @property CarbonImmutable|null $fallback_last_outage_at
 * @property bool $preferred_suspended
 * @property bool $fallback_suspended
 * @property CarbonImmutable|null $preferred_suspended_at
 * @property CarbonImmutable|null $fallback_suspended_at
 * @property CarbonImmutable|null $preferred_probe_started_at
 * @property CarbonImmutable|null $fallback_probe_started_at
 * @property bool $preferred_probing
 * @property bool $fallback_probing
 * @property CarbonImmutable|null $preferred_last_probe_at
 * @property CarbonImmutable|null $fallback_last_probe_at
 * @property CarbonImmutable|null $preferred_stable_since
 * @property CarbonImmutable|null $fallback_stable_since
 * @property int $preferred_probe_successes
 * @property int $fallback_probe_successes
 * @property int|null $preferred_catch_up_limit
 * @property int|null $fallback_catch_up_limit
 * @property int $preferred_batch_successes
 * @property int $fallback_batch_successes
 * @property CarbonImmutable|null $preferred_batch_completed_at
 * @property CarbonImmutable|null $fallback_batch_completed_at
 */
final class FailoverState extends Model
{
    protected $dateFormat = 'Y-m-d H:i:s.u';

    /** @var list<string> Raw cursors can contain private object keys. */
    protected $hidden = ['recovery_checkpoint'];

    /** @var list<string> */
    protected $fillable = [
        'logical_disk',
        'preferred_backend',
        'fallback_backend',
        'active_backend',
        'recovery_phase',
        'recovery_started_at',
        'epoch',
        'fallback_ready',
        'adoption_uuid',
        'adopted_namespace',
        'recovery_checkpoint',
        'preferred_last_success_at',
        'preferred_last_failure_at',
        'preferred_consecutive_successes',
        'preferred_consecutive_failures',
        'preferred_circuit_open_until',
        'fallback_last_success_at',
        'fallback_last_failure_at',
        'fallback_consecutive_successes',
        'fallback_consecutive_failures',
        'fallback_circuit_open_until',
        'last_verified_epoch',
        'last_verified_at',
        'preferred_suspended', 'fallback_suspended',
        'preferred_suspended_at', 'fallback_suspended_at',
        'preferred_last_outage_at', 'fallback_last_outage_at',
        'preferred_probe_started_at', 'fallback_probe_started_at',
        'preferred_probing', 'fallback_probing',
        'preferred_last_probe_at', 'fallback_last_probe_at',
        'preferred_stable_since', 'fallback_stable_since',
        'preferred_probe_successes', 'fallback_probe_successes',
        'preferred_catch_up_limit', 'fallback_catch_up_limit',
        'preferred_batch_successes', 'fallback_batch_successes',
        'preferred_batch_completed_at', 'fallback_batch_completed_at',
    ];

    /** @var array<string, mixed> */
    protected $attributes = [
        'recovery_phase' => RecoveryPhase::Idle->value,
        'epoch' => 1,
        'fallback_ready' => false,
        'preferred_consecutive_successes' => 0,
        'preferred_consecutive_failures' => 0,
        'fallback_consecutive_successes' => 0,
        'fallback_consecutive_failures' => 0,
        'preferred_suspended' => false,
        'fallback_suspended' => false,
        'preferred_probe_successes' => 0,
        'fallback_probe_successes' => 0,
    ];

    public function isAdopting(): bool
    {
        // Older installations may not have the adoption column yet.
        return isset($this->adoption_uuid);
    }

    public function getConnectionName(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function getTable(): string
    {
        return (string) config('resilient-storage.database.tables.failover_states', parent::getTable());
    }

    /** @return array<string, string> */
    protected function casts(): array
    {
        return [
            'recovery_phase' => RecoveryPhase::class,
            'recovery_checkpoint' => 'array',
            'recovery_started_at' => 'datetime',
            'epoch' => 'integer',
            'fallback_ready' => 'boolean',
            'preferred_last_success_at' => 'datetime',
            'preferred_last_failure_at' => 'datetime',
            'preferred_consecutive_successes' => 'integer',
            'preferred_consecutive_failures' => 'integer',
            'preferred_circuit_open_until' => 'datetime',
            'fallback_last_success_at' => 'datetime',
            'fallback_last_failure_at' => 'datetime',
            'fallback_consecutive_successes' => 'integer',
            'fallback_consecutive_failures' => 'integer',
            'fallback_circuit_open_until' => 'datetime',
            'last_verified_epoch' => 'integer',
            'last_verified_at' => 'datetime',
            'preferred_suspended' => 'boolean',
            'fallback_suspended' => 'boolean',
            'preferred_suspended_at' => 'immutable_datetime',
            'fallback_suspended_at' => 'immutable_datetime',
            'preferred_last_outage_at' => 'immutable_datetime',
            'fallback_last_outage_at' => 'immutable_datetime',
            'preferred_probe_started_at' => 'immutable_datetime',
            'fallback_probe_started_at' => 'immutable_datetime',
            'preferred_probing' => 'boolean',
            'fallback_probing' => 'boolean',
            'preferred_last_probe_at' => 'immutable_datetime',
            'fallback_last_probe_at' => 'immutable_datetime',
            'preferred_stable_since' => 'immutable_datetime',
            'fallback_stable_since' => 'immutable_datetime',
            'preferred_probe_successes' => 'integer',
            'fallback_probe_successes' => 'integer',
            'preferred_catch_up_limit' => 'integer',
            'fallback_catch_up_limit' => 'integer',
            'preferred_batch_successes' => 'integer',
            'fallback_batch_successes' => 'integer',
            'preferred_batch_completed_at' => 'immutable_datetime',
            'fallback_batch_completed_at' => 'immutable_datetime',
        ];
    }
}
