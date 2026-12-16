<?php

namespace Ephort\ResilientStorage\Models;

use Carbon\CarbonInterface;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Illuminate\Database\Eloquent\Model;

/**
 * @property string $uuid
 * @property string|null $adoption_uuid
 * @property int $storage_object_state_id
 * @property string $logical_disk
 * @property string $path
 * @property string $path_hash
 * @property int $generation
 * @property int $state_epoch
 * @property ReplicationOperationType $operation_type
 * @property string|null $authoritative_backend
 * @property string|null $source_backend
 * @property string $target_backend
 * @property ReplicationStatus $status
 * @property string|null $checksum
 * @property array<string, mixed>|null $object_metadata
 * @property CarbonInterface|null $source_applied_at
 * @property CarbonInterface|null $target_applied_at
 * @property int $attempts
 * @property int $execution_failures
 * @property CarbonInterface|null $dispatch_until
 * @property CarbonInterface|null $available_at
 * @property string|null $lease_token
 * @property CarbonInterface|null $lease_expires_at
 * @property CarbonInterface|null $processing_started_at
 * @property string|null $last_error
 * @property CarbonInterface|null $completed_at
 * @property CarbonInterface $created_at
 */
final class ReplicationOperation extends Model
{
    protected $dateFormat = 'Y-m-d H:i:s.u';

    protected $primaryKey = 'uuid';

    protected $keyType = 'string';

    public $incrementing = false;

    /** @var list<string> */
    protected $fillable = [
        'uuid',
        'adoption_uuid',
        'storage_object_state_id',
        'logical_disk',
        'path',
        'path_hash',
        'generation',
        'state_epoch',
        'operation_type',
        'authoritative_backend',
        'source_backend',
        'target_backend',
        'status',
        'checksum',
        'object_metadata',
        'source_applied_at',
        'target_applied_at',
        'attempts',
        'available_at',
        'lease_token',
        'lease_expires_at',
        'processing_started_at',
        'last_error',
        'completed_at',
    ];

    /** @var array<string, mixed> */
    protected $attributes = [
        'status' => ReplicationStatus::Preparing->value,
        'attempts' => 0,
    ];

    public function getConnectionName(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function getTable(): string
    {
        return (string) config('resilient-storage.database.tables.replication_operations', parent::getTable());
    }

    /** @return array<string, string> */
    protected function casts(): array
    {
        return [
            'storage_object_state_id' => 'integer',
            'generation' => 'integer',
            'state_epoch' => 'integer',
            'operation_type' => ReplicationOperationType::class,
            'status' => ReplicationStatus::class,
            'object_metadata' => 'array',
            'source_applied_at' => 'datetime',
            'target_applied_at' => 'datetime',
            'attempts' => 'integer',
            'execution_failures' => 'integer',
            'dispatch_until' => 'datetime',
            'available_at' => 'datetime',
            'lease_expires_at' => 'datetime',
            'processing_started_at' => 'datetime',
            'completed_at' => 'datetime',
        ];
    }
}
