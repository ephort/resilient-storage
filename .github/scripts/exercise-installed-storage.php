<?php

declare(strict_types=1);

use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Contracts\Console\Kernel;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Storage;

$applicationRoot = $argv[1] ?? null;

if (! is_string($applicationRoot) || ! is_file($applicationRoot.'/bootstrap/app.php')) {
    throw new InvalidArgumentException('A disposable Laravel application path is required.');
}

require $applicationRoot.'/vendor/autoload.php';
$app = require $applicationRoot.'/bootstrap/app.php';
$app->make(Kernel::class)->bootstrap();

if (! $app->configurationIsCached()
    || config('filesystems.disks.documents.automatic_failover') !== false
    || config('resilient-storage.automatic_failover') !== false) {
    throw new RuntimeException('The installation must use cached configuration with automatic failover disabled.');
}

$key = 'installation-'.bin2hex(random_bytes(12)).'.txt';
$disk = Storage::disk('documents');
$fallback = Storage::disk('documents-fallback');
$drain = static function (string $role = 'replication'): void {
    if (Artisan::call('resilient-storage:work', [
        '--role' => $role,
        '--stop-when-empty' => true,
    ]) !== 0) {
        throw new RuntimeException('The installation replication worker failed.');
    }
};

try {
    $physicalConfiguration = config('filesystems.disks.documents-primary');
    $namedPhysical = Storage::disk('documents-primary');
    $packagePhysical = app(PhysicalDiskFactory::class)->disk('documents-primary');
    $events = collect(app(Schedule::class)->events())->filter(fn ($event): bool => str_contains($event->command ?? '', 'resilient-storage:'));
    if ($packagePhysical === $namedPhysical
        || Storage::disk('documents-primary') !== $namedPhysical
        || config('filesystems.disks.documents-primary') !== $physicalConfiguration
        || config('filesystems.disks.local.driver') !== 'local'
        || $events->count() !== 4) {
        throw new RuntimeException('The installation must isolate S3 adapters and register opted-in package maintenance.');
    }

    if (! $disk->put($key, 'bootstrap') || $disk->get($key) !== 'bootstrap' || $fallback->exists($key)) {
        throw new RuntimeException('The logical write/read did not leave standby work for the Redis worker.');
    }

    $drain();

    if ($fallback->get($key) !== 'bootstrap') {
        throw new RuntimeException('Redis/rclone replication did not copy the new object.');
    }

    if (! $disk->put($key, 'replacement') || $disk->get($key) !== 'replacement') {
        throw new RuntimeException('Replacing an existing object through the logical disk failed.');
    }
    $drain();
    $stream = $disk->readStream($key);
    try {
        if (! is_resource($stream) || stream_get_contents($stream) !== 'replacement'
            || $fallback->get($key) !== 'replacement' || $disk->size($key) !== strlen('replacement')) {
            throw new RuntimeException('Replicated replacement bytes, stream, or metadata did not match.');
        }
    } finally {
        if (is_resource($stream)) {
            fclose($stream);
        }
    }

    if (! $disk->delete($key)) {
        throw new RuntimeException('The logical delete failed.');
    }

    $drain();

    if (Storage::disk('documents-primary')->exists($key) || $fallback->exists($key)) {
        throw new RuntimeException('Redis/rclone replication did not delete the object from both backends.');
    }

    $beforeHealth = FailoverState::query()->where('logical_disk', 'documents')->firstOrFail();

    if (Artisan::call('resilient-storage:monitor', ['--disk' => ['documents']]) !== 0) {
        throw new RuntimeException('The health monitor did not dispatch.');
    }

    $drain('health');
    $afterHealth = $beforeHealth->fresh();

    if ($afterHealth->preferred_consecutive_successes <= $beforeHealth->preferred_consecutive_successes
        || $afterHealth->fallback_consecutive_successes <= $beforeHealth->fallback_consecutive_successes) {
        throw new RuntimeException('The health worker did not record successful observations for both backends.');
    }

    if (Artisan::call('resilient-storage:verify', ['disk' => 'documents']) !== 0
        || ! FailoverState::query()->where('logical_disk', 'documents')->firstOrFail()->fallback_ready) {
        throw new RuntimeException('Full verification did not mark the fallback ready.');
    }

    fwrite(STDOUT, "Installed disk write/read, asynchronous copy/delete, health worker, and full verification passed.\n");
} finally {
    // Remove only this fixture's unique key, even when a smoke assertion fails.
    Storage::disk('documents-primary')->delete($key);
    $fallback->delete($key);
}
