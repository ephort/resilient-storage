<?php

use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Illuminate\Contracts\Console\Kernel;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Storage;

if (PHP_SAPI !== 'cli' || getenv('APP_ENV') !== 'testing' || ! is_file('clock') || is_file('.env')) {
    throw new RuntimeException('Run through the disposable application launcher.');
}

require getcwd().'/vendor/autoload.php';
$app = require getcwd().'/bootstrap/app.php';
$app->make(Kernel::class)->bootstrap();

$path = 'fixture.bin';
$command = $argv[1] ?? '';
if (str_starts_with($command, 'adoption-')) {
    $client = Storage::disk('primary')->getClient();
    $source = ['Bucket' => config('filesystems.disks.primary.bucket'), 'Key' => $path];
    if ($command === 'adoption-crash-source' || $command === 'adoption-crash-target') {
        // Exit inside the real worker transaction, after remote verification but before commit.
        if ($command === 'adoption-crash-source') {
            ObjectState::creating(static function (ObjectState $object) use ($path): void {
                if ($object->path === $path) {
                    exit(86);
                }
            });
        } else {
            ReplicationOperation::updating(static function (ReplicationOperation $operation) use ($path): void {
                if ($operation->path === $path && $operation->status === ReplicationStatus::Completed) {
                    exit(87);
                }
            });
        }
        Artisan::call('resilient-storage:work', ['--once' => true]);
        throw new RuntimeException('Worker missed the expected interruption point.');
    }
    if ($command === 'adoption-expire-lock') {
        // Redis TTLs use wall time. Simulate expiry only after the fixture's worker exited.
        Cache::store('redis')->lock('resilient-storage:object:'.hash('sha256', "photos\0".$path))->forceRelease();
        echo 'true';

        return;
    }
    if ($command === 'adoption-snapshot') {
        $snapshot = [];
        foreach (['primary', 'fallback'] as $name) {
            $bucket = config("filesystems.disks.$name.bucket");
            $provider = Storage::disk($name)->getClient();
            foreach (ObjectState::orderBy('path')->get() as $object) {
                $copy = $provider->getObject(['Bucket' => $bucket, 'Key' => $object->path]);
                $digest = hash('sha256', (string) $copy['Body']);
                if ($object->generation !== 1 || $object->checksum !== $digest
                    || $copy['Metadata']['resilient-operation-uuid'] !== $object->latest_operation_uuid) {
                    throw new RuntimeException('Unexpected managed generation.');
                }
                $snapshot[$name][] = [$digest, $object->latest_operation_uuid, $copy['LastModified']->getTimestamp()];
            }
        }
        echo json_encode($snapshot, JSON_THROW_ON_ERROR);

        return;
    }
    if ($command === 'adoption-seed' || $command === 'adoption-scale') {
        $count = $command === 'adoption-scale' ? 1000 : 64;
        for ($i = 1; $i <= $count; $i++) {
            $client->putObject([
                'Bucket' => $source['Bucket'], 'Key' => "history/$i.bin", 'IfNoneMatch' => '*',
                'Body' => random_bytes($i === 64 ? 16 * 1024 * 1024 : 4096), 'ContentType' => 'application/octet-stream',
            ]);
        }
        if ($command === 'adoption-scale') {
            echo json_encode($count);

            return;
        }
    }
    if (in_array($command, ['adoption-add-extra', 'adoption-remove-extra'], true)) {
        $fallback = Storage::disk('fallback')->getClient();
        $extra = ['Bucket' => config('filesystems.disks.fallback.bucket'), 'Key' => 'extra-fixture.bin'];
        if ($command === 'adoption-add-extra') {
            $fallback->putObject($extra + ['Body' => 'foreign', 'IfNoneMatch' => '*']);
        } else {
            if ((string) $fallback->getObject($extra)['Body'] !== 'foreign') {
                throw new RuntimeException('Unexpected change to the fallback-only fixture.');
            }
            $fallback->deleteObject($extra);
        }
        echo 'true';

        return;
    }
    $result = match ($command) {
        'adoption-seed' => $client->putObject($source + [
            'Body' => stream_get_contents(STDIN), 'ContentType' => 'application/octet-stream',
            'CacheControl' => 'private, max-age=600', 'Metadata' => ['owner' => 'fixture'], 'IfNoneMatch' => '*',
        ])['ETag'],
        'adoption-headers' => array_intersect_key($client->headObject($source)->toArray(),
            array_flip(['ETag', 'ContentType', 'CacheControl', 'Metadata'])),
        'adoption-drop-delivery' => Queue::connection(config('resilient-storage.queue.connection'))
            ->clear(config('resilient-storage.queue.name')),
        'adoption-run' => Adoption::orderByDesc('epoch')->firstOrFail()->only(['status', 'completed_count', 'verified_count', 'blocked_reason']),
        default => throw new InvalidArgumentException('Unknown adoption command.'),
    };
    echo json_encode($result, JSON_THROW_ON_ERROR);

    return;
}
if ($command !== 'inspect') {
    $disk = Storage::disk('photos');
    $result = match ($command) {
        'put' => $disk->put($path, stream_get_contents(STDIN)),
        'get' => hash('sha256', $disk->get($path)),
        'delete' => $disk->delete($path),
        'exists' => $disk->exists($path),
        default => throw new InvalidArgumentException('Unknown storage command.'),
    };
    echo json_encode($result, JSON_THROW_ON_ERROR);

    return;
}

$state = FailoverState::query()->sole();
$object = ObjectState::query()->where('path', $path)->first();
$operation = $object ? ReplicationOperation::query()->findOrFail($object->latest_operation_uuid) : null;
$queue = Queue::connection(config('resilient-storage.queue.connection'));
$physical = [];
if (in_array('--physical', $argv, true)) {
    foreach (['primary', 'fallback'] as $name) {
        $disk = Storage::disk($name);
        $physical[$name] = $disk->exists($path) ? hash('sha256', $disk->get($path)) : null;
    }
}

echo json_encode([
    'active' => $state->active_backend,
    'ready' => $state->fallback_ready,
    'checked' => $state->recovery_checkpoint['count'] ?? null,
    'epoch' => $state->epoch,
    'verified' => $state->last_verified_epoch,
    'verifiedAt' => $state->last_verified_at?->timestamp,
    'primary' => $state->preferred_suspended,
    'fallback' => $state->fallback_suspended,
    'successes' => $state->preferred_probe_successes,
    'stable' => $state->preferred_stable_since?->timestamp,
    'operation' => $operation?->only([
        'uuid', 'generation', 'status', 'attempts', 'execution_failures', 'dispatch_until',
        'authoritative_backend', 'source_backend', 'target_backend', 'operation_type',
    ]),
    'replication' => $queue->size(config('resilient-storage.queue.name')),
    'health' => $queue->size(config('resilient-storage.queue.health_name')),
    'failed' => DB::table('failed_jobs')->count(),
    'physical' => $physical,
], JSON_THROW_ON_ERROR);
