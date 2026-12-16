<?php

namespace Ephort\ResilientStorage\Models;

use Carbon\CarbonInterface;
use Illuminate\Database\Eloquent\Model;

/**
 * @property int $id
 * @property string $adoption_uuid
 * @property string $path
 * @property string $path_hash
 * @property int $size
 * @property string $etag
 * @property string|null $target_etag
 * @property string|null $checksum
 * @property string|null $attributes_hash
 * @property string $status
 * @property string|null $operation_uuid
 * @property string|null $lease_token
 * @property CarbonInterface|null $lease_expires_at
 * @property CarbonInterface $created_at
 * @property CarbonInterface $updated_at
 */
final class AdoptionItem extends Model
{
    protected $dateFormat = 'Y-m-d H:i:s.u';

    /** @var list<string> */
    protected $fillable = [
        'adoption_uuid',
        'path',
        'path_hash',
        'size',
        'etag',
        'status',
        'operation_uuid',
        'lease_token',
        'lease_expires_at',
    ];

    /** @var array<string, mixed> */
    protected $attributes = [
        'status' => 'pending',
    ];

    public function getConnectionName(): ?string
    {
        $connection = config('resilient-storage.database.connection');

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    public function getTable(): string
    {
        return (string) config('resilient-storage.database.tables.adoption_items', 'resilient_storage_adoption_items');
    }

    /** @return array<string, string> */
    protected function casts(): array
    {
        return [
            'size' => 'integer',
            'lease_expires_at' => 'datetime',
        ];
    }
}
