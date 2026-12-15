<?php

declare(strict_types=1);

use Composer\InstalledVersions;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\NoStorageBackendAvailableException;
use Ephort\ResilientStorage\Exceptions\StorageAuthenticationException;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use GuzzleHttp\Client;
use Illuminate\Contracts\Console\Kernel;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Storage;
use Symfony\Component\Process\Process;

$root = getenv('RESILIENT_S3_ACCEPTANCE_ROOT');
$manifest = is_string($root) && is_file($root.'/isolation.json')
    ? json_decode(file_get_contents($root.'/isolation.json'), true) : null;
if (! is_string($root) || ! is_array($manifest)
    || ! str_starts_with(basename($root), 'resilient-s3-acceptance-')
    || ! preg_match('/^[a-f0-9]{24}$/', $manifest['id'] ?? '')
    || getenv('RESILIENT_S3_ACCEPTANCE_PREFIX') !== 'resilient-acceptance/'.$manifest['id']
    || realpath(dirname(__DIR__, 2)) !== realpath($root.'/app')) {
    fwrite(STDERR, "Use the isolated package acceptance runner.\n");
    exit(1);
}

// Reject unsafe settings before application bootstrap or migrations.
foreach ([
    'APP_ENV' => 'testing',
    'APP_BASE_PATH' => $root.'/app',
    'LARAVEL_STORAGE_PATH' => $root.'/storage',
    'APP_CONFIG_CACHE' => $root.'/config.php',
    'DB_CONNECTION' => 'mysql',
    'DB_URL' => '',
    'DB_HOST' => '127.0.0.1',
    'DB_DATABASE' => 'resilient_s3_acceptance',
    'DB_PORT' => (string) ($manifest['mysql_port'] ?? ''),
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PORT' => (string) ($manifest['redis_port'] ?? ''),
    'RESILIENT_STORAGE_DB_CONNECTION' => 'mysql',
    'RESILIENT_S3_ACCEPTANCE_GATE' => $root.'/gate.state',
] as $name => $expected) {
    if (getenv($name) !== $expected || (in_array($name, ['DB_PORT', 'REDIS_PORT'], true) && $expected === '')) {
        fwrite(STDERR, 'Acceptance isolation failure: '.$name."\n");
        exit(1);
    }
}
foreach (['PRIMARY', 'FALLBACK'] as $role) {
    foreach (['ENDPOINT', 'BUCKET'] as $field) {
        if (getenv("{$role}_S3_{$field}") !== ($manifest[strtolower($role.'_'.$field)] ?? null)) {
            fwrite(STDERR, "S3 target does not match the isolation manifest.\n");
            exit(1);
        }
    }
}

require dirname(__DIR__, 2).'/vendor/autoload.php';

final class RealS3Exercise
{
    private int $assertions = 0;

    public static function redact(string $message): string
    {
        foreach (['PRIMARY_S3_KEY', 'PRIMARY_S3_SECRET', 'FALLBACK_S3_KEY', 'FALLBACK_S3_SECRET', 'DB_PASSWORD', 'APP_KEY'] as $name) {
            $value = getenv($name);
            if (is_string($value) && $value !== '') {
                $message = str_replace($value, '<REDACTED>', $message);
            }
        }

        return $message;
    }

    private function check(bool $condition, string $label): void
    {
        if (! $condition) {
            throw new RuntimeException($label);
        }
        $this->assertions++;
        fwrite(STDOUT, 'PASS: '.$label."\n");
    }

    private function command(string $name, array $arguments = []): void
    {
        if (Artisan::call($name, $arguments) !== 0) {
            throw new RuntimeException($name.': '.self::redact(Artisan::output()));
        }
    }

    private function state(): FailoverState
    {
        return FailoverState::query()->where('logical_disk', 'documents')->firstOrFail();
    }

    private function unfinished(): int
    {
        return ReplicationOperation::query()->whereIn('status', [
            ReplicationStatus::Preparing->value, ReplicationStatus::Pending->value,
            ReplicationStatus::Processing->value, ReplicationStatus::Failed->value,
        ])->count();
    }

    private function worker(string $role = 'replication'): void
    {
        $process = new Process([
            PHP_BINARY, '-d', 'variables_order=EGPCS', 'artisan', 'resilient-storage:work',
            '--role='.$role, '--stop-when-empty',
        ], base_path(), [
            'RESILIENT_STORAGE_AUTOMATIC_FAILOVER' => config('resilient-storage.automatic_failover') ? 'true' : 'false',
            'RESILIENT_STORAGE_AUTOMATIC_FAILBACK' => config('resilient-storage.automatic_failback') ? 'true' : 'false',
        ]);
        $process->setTimeout(420)->run();
        $this->check($process->isSuccessful(), 'Independent '.$role.' worker completed: '.self::redact($process->getErrorOutput()));
    }

    private function gate(bool $available): void
    {
        file_put_contents(getenv('RESILIENT_S3_ACCEPTANCE_GATE'), $available ? 'up' : 'down');
    }

    private function health(int $probes = 6, bool $drain = false): void
    {
        for ($i = 0; $i < $probes; $i++) {
            if ($i > 0) {
                sleep(60);
            }
            $this->command('resilient-storage:monitor', ['--disk' => ['documents']]);
            $this->worker('health');
            if ($drain) {
                $this->command('resilient-storage:sweep');
                $this->worker();
                if ($this->state()->active_backend === 'acceptance-primary') {
                    break;
                }
            }
        }
    }

    public function run(): void
    {
        // Arrange: a blank application and package-owned disposable MySQL state.
        $this->check(app()->environment('testing') && ! app()->configurationIsCached(), 'Isolated uncached blank application');
        $this->check(app('db')->connection()->getDriverName() === 'mysql'
            && app('db')->connection()->getDatabaseName() === 'resilient_s3_acceptance', 'Dedicated MySQL connection');
        $this->check(! config('resilient-storage.automatic_failover')
            && ! config('resilient-storage.automatic_failback'), 'Automatic transitions start disabled');
        $this->command('resilient-storage:install');
        $this->command('migrate', ['--force' => true, '--no-interaction' => true]);
        $this->command('resilient-storage:initialize', ['--disk' => ['documents']]);
        config()->set(['resilient-storage.automatic_failover' => true, 'resilient-storage.automatic_failback' => true]);
        $disk = Storage::disk('documents');
        $factory = app(PhysicalDiskFactory::class);
        $primary = $factory->disk('acceptance-primary');
        $fallback = $factory->disk('acceptance-fallback');

        // Act / Assert: normal replication, metadata, genuine missing objects.
        foreach (['existing.txt' => 'pre-outage bytes', 'replacement.txt' => 'old bytes', 'deleted.txt' => 'delete me'] as $key => $bytes) {
            $this->check($disk->put($key, $bytes, ['mimetype' => 'text/plain']), 'Logical upload '.$key);
            $this->check($primary->get($key) === $bytes && $fallback->get($key) === $bytes, 'Matching primary/standby bytes '.$key);
        }
        $head = $primary->getClient()->headObject([
            'Bucket' => config('filesystems.disks.acceptance-primary.bucket'),
            'Key' => getenv('RESILIENT_S3_ACCEPTANCE_PREFIX').'/existing.txt',
        ]);
        $this->check($head['ContentType'] === 'text/plain'
            && $head['Metadata']['resilient-checksum'] === hash('sha256', 'pre-outage bytes')
            && $head['Metadata']['resilient-visibility'] === 'private', 'MIME type, checksum identity and private visibility metadata');
        foreach (['acceptance-primary' => $primary, 'acceptance-fallback' => $fallback] as $name => $physical) {
            $url = $physical->getClient()->getObjectUrl(
                config('filesystems.disks.'.$name.'.bucket'),
                getenv('RESILIENT_S3_ACCEPTANCE_PREFIX').'/existing.txt',
            );
            $response = (new Client(['timeout' => 5, 'http_errors' => false]))->get($url);
            $this->check($response->getStatusCode() === 403, 'Anonymous known-object access denied on '.$name);
        }
        $this->check(! $disk->exists('never-created.txt')
            && $this->state()->active_backend === 'acceptance-primary', 'Genuine missing object does not switch providers');
        $this->check($this->unfinished() === 0 && ! $this->state()->fallback_ready, 'Matching copies alone do not establish readiness');

        config()->set('resilient-storage.standby.enabled', false);
        $this->check($disk->put('async.txt', 'queued bytes'), 'Write succeeds with deferred standby replication');
        $this->check(! $fallback->exists('async.txt') && $this->unfinished() > 0, 'Unfinished replication is durable in MySQL');
        $this->worker();
        $this->check($fallback->get('async.txt') === 'queued bytes' && $this->unfinished() === 0, 'Real Redis/rclone replication converges');
        config()->set('resilient-storage.standby.enabled', true);

        $this->gate(available: false);
        $blocked = false;
        try {
            $disk->get('existing.txt');
        } catch (NoStorageBackendAvailableException) {
            $blocked = true;
        }
        $this->check($blocked && $this->state()->active_backend === 'acceptance-primary', 'Unverified fallback cannot be promoted');
        $this->gate(available: true);
        $this->health(probes: 1);
        $this->command('resilient-storage:verify', ['disk' => 'documents']);
        $this->check($this->state()->fallback_ready, 'Full real-provider verification establishes readiness');

        // Act / Assert: pre-outage objects, streams, writes and tombstones survive.
        $this->gate(available: false);
        $this->check($disk->get('existing.txt') === 'pre-outage bytes', 'Pre-outage object stays available during primary outage');
        $this->check($this->state()->active_backend === 'acceptance-fallback', 'Request-time automatic failover');
        $stream = $disk->readStream('async.txt');
        try {
            $this->check(is_resource($stream) && stream_get_contents($stream) === 'queued bytes', 'Pre-outage stream stays available');
        } finally {
            if (is_resource($stream)) {
                fclose($stream);
            }
        }
        $this->check($disk->put('replacement.txt', 'new bytes'), 'Replacement during outage');
        $this->check($disk->put('new.txt', 'outage upload'), 'New upload during outage');
        $this->check($disk->delete('deleted.txt') && ! $disk->exists('deleted.txt'), 'Delete tombstone remains effective during outage');
        $this->check($disk->get('replacement.txt') === 'new bytes' && $disk->get('new.txt') === 'outage upload', 'Outage writes remain readable');
        $this->check($this->unfinished() === 3, 'Three preferred-target operations remain durable');

        // Act / Assert: recovery cannot expose stale data or cut over early.
        $this->gate(available: true);
        $this->check($primary->get('replacement.txt') === 'old bytes'
            && $primary->exists('deleted.txt') && ! $primary->exists('new.txt'), 'Restored primary initially contains stale data');
        $this->check($disk->get('replacement.txt') === 'new bytes'
            && ! $disk->exists('deleted.txt') && $this->state()->active_backend === 'acceptance-fallback', 'Sticky fallback prevents stale reads and resurrection');
        $this->health(probes: 7);
        $recovering = $this->state();
        app()->call([new FinalizeStorageRecovery('documents', $recovering->epoch), 'handle']);
        $this->check($this->state()->active_backend === 'acceptance-fallback'
            && $this->state()->recovery_phase === RecoveryPhase::Recovering && $this->unfinished() === 3, 'Recovery threshold and finalizer backlog guard prevent early failback');
        $this->check($disk->put('recovery.txt', 'recovery upload'), 'Fallback remains writable during recovery');
        $this->health(probes: 13, drain: true);
        $recovered = $this->state();
        $this->check($this->unfinished() === 0
            && $recovered->active_backend === 'acceptance-primary'
            && $recovered->recovery_phase === RecoveryPhase::Idle
            && $recovered->last_verified_epoch === $recovered->epoch - 1, 'Verified automatic failback after real reconciliation');
        foreach ([
            'existing.txt' => 'pre-outage bytes', 'replacement.txt' => 'new bytes',
            'new.txt' => 'outage upload', 'async.txt' => 'queued bytes', 'recovery.txt' => 'recovery upload',
        ] as $key => $bytes) {
            $this->check($primary->get($key) === $bytes && $fallback->get($key) === $bytes
                && $disk->get($key) === $bytes, 'Final convergence '.$key);
        }
        $this->check(! $primary->exists('deleted.txt') && ! $fallback->exists('deleted.txt')
            && ! $disk->exists('deleted.txt'), 'Deleted object absent on both providers after recovery');
        $this->command('resilient-storage:verify', ['disk' => 'documents']);
        $this->check($this->state()->fallback_ready && $this->unfinished() === 0, 'Final full verification');

        // Act / Assert: authentication failures remain fail-closed, not outages.
        $key = config('filesystems.disks.acceptance-primary.key');
        try {
            config()->set('filesystems.disks.acceptance-primary.key', 'deliberately-invalid-acceptance-key');
            Storage::forgetDisk('documents');
            $rejected = false;
            try {
                Storage::disk('documents')->get('existing.txt');
            } catch (StorageAuthenticationException) {
                $rejected = true;
            }
            $this->check($rejected && $this->state()->active_backend === 'acceptance-primary', 'Invalid credentials fail closed without failover');
        } finally {
            config()->set('filesystems.disks.acceptance-primary.key', $key);
            Storage::forgetDisk('documents');
        }
        fwrite(STDOUT, json_encode([
            'completed' => true,
            'assertions' => $this->assertions,
            'php' => PHP_VERSION,
            'laravel' => InstalledVersions::getPrettyVersion('laravel/framework'),
        ], JSON_THROW_ON_ERROR)."\n");
    }
}

try {
    $app = require dirname(__DIR__, 2).'/bootstrap/app.php';
    $app->make(Kernel::class)->bootstrap();
    (new RealS3Exercise)->run();
} catch (Throwable $failure) {
    fwrite(STDERR, 'Acceptance failed: '.$failure::class.': '.RealS3Exercise::redact($failure->getMessage())."\n");
    exit(1);
} finally {
    file_put_contents($root.'/gate.state', 'up');
}
