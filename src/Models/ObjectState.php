<?php

namespace Ephort\ResilientStorage\Models;

use Carbon\CarbonInterface;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Illuminate\Database\Eloquent\Model;

/**
 * @property int $id
 * @property string $logical_disk
 * @property string $path
 * @property string $path_hash
 * @property int $generation
 * @property DesiredObjectState $desired_state
 * @property string|null $checksum
 * @property string|null $latest_operation_uuid
 * @property CarbonInterface|null $tombstoned_at
 */
final class ObjectState extends Model
{
    /** @var list<string> */
    protected $fillable = [
        'logical_disk',
        'path',
        'path_hash',
        'generation',
        'desired_state',
        'checksum',
        'latest_operation_uuid',
        'tombstoned_at',
    ];

    /** @var array<string, mixed> */
    protected $attributes = [
        'generation' => 0,
    ];

    public function getConnectionName(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function getTable(): string
    {
        return (string) config('resilient-storage.database.tables.object_states', parent::getTable());
    }

    /** @return array<string, string> */
    protected function casts(): array
    {
        return [
            'generation' => 'integer',
            'desired_state' => DesiredObjectState::class,
            'tombstoned_at' => 'datetime',
        ];
    }
}
