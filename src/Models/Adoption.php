<?php

namespace Ephort\ResilientStorage\Models;

use Carbon\CarbonInterface;
use Illuminate\Database\Eloquent\Model;

/**
 * @property string $uuid
 * @property string $logical_disk
 * @property string $status
 * @property int $epoch
 * @property int $revision
 * @property string $fingerprint
 * @property string|null $cursor Last admitted raw object key.
 * @property bool $discovery_complete
 * @property int $discovered_count
 * @property int $discovered_bytes
 * @property int $completed_count
 * @property int $completed_bytes
 * @property CarbonInterface|null $verification_started_at
 * @property bool $waiting_for_probe
 * @property string|null $source_cursor
 * @property string|null $target_cursor
 * @property int $verified_count
 * @property int $verified_bytes
 * @property string|null $blocked_reason
 * @property CarbonInterface $created_at
 * @property CarbonInterface $updated_at
 */
final class Adoption extends Model
{
    protected $dateFormat = 'Y-m-d H:i:s.u';

    protected $primaryKey = 'uuid';

    protected $keyType = 'string';

    public $incrementing = false;

    /** @var list<string> */
    protected $fillable = [
        'uuid',
        'logical_disk',
        'status',
        'epoch',
        'fingerprint',
        'cursor',
        'discovery_complete',
        'discovered_count',
        'discovered_bytes',
        'completed_count',
        'completed_bytes',
        'blocked_reason',
    ];

    /** @var array<string, mixed> */
    protected $attributes = [
        'revision' => 0,
        'verified_count' => 0,
        'verified_bytes' => 0,
        'discovery_complete' => false,
        'discovered_count' => 0,
        'discovered_bytes' => 0,
        'completed_count' => 0,
        'completed_bytes' => 0,
    ];

    public function getConnectionName(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function getTable(): string
    {
        return (string) config('resilient-storage.database.tables.adoptions', 'resilient_storage_adoptions');
    }

    /** @return array<string, string> */
    protected function casts(): array
    {
        return [
            'epoch' => 'integer',
            'revision' => 'integer',
            'verified_count' => 'integer',
            'verified_bytes' => 'integer',
            'verification_started_at' => 'immutable_datetime',
            'waiting_for_probe' => 'boolean',
            'discovery_complete' => 'boolean',
            'discovered_count' => 'integer',
            'discovered_bytes' => 'integer',
            'completed_count' => 'integer',
            'completed_bytes' => 'integer',
        ];
    }
}
