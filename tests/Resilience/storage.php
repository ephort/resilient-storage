<?php

use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Illuminate\Contracts\Console\Kernel;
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
