<?php

declare(strict_types=1);

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Illuminate\Support\Facades\Bus;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\ResilientStorageServiceProvider;
use Illuminate\Contracts\Console\Kernel;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Storage;

$applicationRoot = $argv[1] ?? null;

if (! is_string($applicationRoot) || ! is_file($applicationRoot.'/bootstrap/app.php')) {
    throw new InvalidArgumentException('A blank Laravel application path is required.');
}

require $applicationRoot.'/vendor/autoload.php';

$app = require $applicationRoot.'/bootstrap/app.php';
$app->make(Kernel::class)->bootstrap();

if ($app->getProvider(ResilientStorageServiceProvider::class) === null) {
    throw new RuntimeException('Composer package discovery did not register the service provider.');
}

$preferredRoot = $applicationRoot.'/storage/app/resilient-primary';
$fallbackRoot = $applicationRoot.'/storage/app/resilient-fallback';
$spoolRoot = $applicationRoot.'/storage/app/resilient-spool';

foreach ([$preferredRoot, $fallbackRoot, $spoolRoot] as $directory) {
    if (! is_dir($directory) && ! mkdir($directory, 0777, true) && ! is_dir($directory)) {
        throw new RuntimeException("Unable to create test directory [{$directory}].");
    }
}

config()->set([
    'database.default' => 'mysql',
    'database.connections.mysql.host' => getenv('DB_HOST') ?: '127.0.0.1',
    'database.connections.mysql.port' => getenv('DB_PORT') ?: '3306',
    'database.connections.mysql.database' => getenv('DB_DATABASE') ?: 'resilient_storage',
    'database.connections.mysql.username' => getenv('DB_USERNAME') ?: 'root',
    'database.connections.mysql.password' => getenv('DB_PASSWORD') ?: '',
    'cache.default' => 'array',
    'resilient-storage.locks.store' => 'array',
    'resilient-storage.spool.path' => $spoolRoot,
    'filesystems.disks.installation-local-primary' => [
        'driver' => 'local',
        'root' => $preferredRoot,
        'throw' => true,
        'resilient_timeout_enforced' => true,
        'resilient_timeout_seconds' => 5,
    ],
    'filesystems.disks.installation-local-fallback' => [
        'driver' => 'local',
        'root' => $fallbackRoot,
        'throw' => true,
        'resilient_timeout_enforced' => true,
        'resilient_timeout_seconds' => 5,
    ],
    'filesystems.disks.installation-local' => [
        'driver' => 'resilient',
        'name' => 'installation-local',
        'preferred' => 'installation-local-primary',
        'fallback' => 'installation-local-fallback',
    ],
]);

$app->instance(ReplicationExecutor::class, new class implements ReplicationExecutor
{
    public function inspectObjectIdentity(string $disk, string $path): ObjectIdentityResult
    {
        throw new LogicException('The installation probe does not run asynchronous replication.');
    }

    public function copyObject(
        string $sourceDisk,
        string $targetDisk,
        string $path,
        ReplicationIdentity $expectedIdentity,
    ): ReplicationResult {
        $bytes = Storage::disk($sourceDisk)->get($path);
        if (hash('sha256', $bytes) !== $expectedIdentity->checksum || ! Storage::disk($targetDisk)->put($path, $bytes)) {
            throw new RuntimeException('Unexpected local replica identity.');
        }

        return ReplicationResult::success('Copied.');
    }

    public function deleteObject(string $targetDisk, string $path, int $expectedGeneration): ReplicationResult
    {
        throw new LogicException('The installation probe does not run asynchronous replication.');
    }

    public function verifyOneWay(
        string $sourceDisk,
        string $targetDisk,
        ReplicationScope $scope,
    ): ReplicationResult {
        throw new LogicException('The installation probe does not run asynchronous replication.');
    }
});

if (Artisan::call('resilient-storage:install') !== 0
    || Artisan::call('resilient-storage:install') !== 0
    || Artisan::call('migrate:fresh', ['--force' => true]) !== 0
    || Artisan::call('resilient-storage:initialize') !== 0) {
    throw new RuntimeException('The installed package could not prepare, migrate, or initialize.');
}

if (is_file($applicationRoot.'/config/resilient-storage.php')
    || glob($applicationRoot.'/database/migrations/*resilient_storage*.php') !== []) {
    throw new RuntimeException('Native installation must not copy configuration or migrations into the application.');
}

if (! Storage::disk('installation-local')->put('installation-probe.txt', 'installed')
    || file_get_contents($preferredRoot.'/installation-probe.txt') !== 'installed'
    || file_get_contents($fallbackRoot.'/installation-probe.txt') !== 'installed') {
    throw new RuntimeException('The installed resilient filesystem did not write to both backends.');
}

$cachedRun = $app->configurationIsCached();
if (config('resilient-storage.health.recovery_threshold') !== ($cachedRun ? 7 : 5)
    || config('resilient-storage.health.minimum_stable_seconds') !== 300
    || config('resilient-storage.health.failback_stable_seconds') !== 900) {
    throw new RuntimeException('Unexpected recovery settings.');
}
$at = CarbonImmutable::now()->startOfMinute();
CarbonImmutable::setTestNow($at);
ProviderRecovery::suspend(logicalDisk: 'installation-local', backend: 'installation-local-fallback', at: $at);
Bus::fake();
$path = $cachedRun ? 'cached.txt' : 'defaults.txt';
if (! Storage::disk('installation-local')->put($path, 'recover') || is_file($fallbackRoot.'/'.$path)) {
    throw new RuntimeException('A suspended standby was not deferred.');
}
for ($minute = 1; $minute <= ($cachedRun ? 7 : 6); $minute++) {
    CarbonImmutable::setTestNow($at->addMinutes($minute));
    $app->call([new MonitorStorageHealth('installation-local'), 'handle']);
    $ids = $app->make(ReplicationOutbox::class)->dispatchableUuids(CarbonImmutable::now(), 1);
    if ($ids !== [] && $minute < ($cachedRun ? 7 : 6)) {
        throw new RuntimeException('Replication reopened too early.');
    }
}
if (count($ids) !== 1) {
    throw new RuntimeException('The original obligation did not resume.');
}
$app->call([new ReplicateStorageOperation($ids[0]), 'handle']);
if (file_get_contents($fallbackRoot.'/'.$path) !== 'recover') {
    throw new RuntimeException('The original operation failed to converge.');
}
CarbonImmutable::setTestNow();
if ($cachedRun) {
    fwrite(STDOUT, "Cached application recovery passed.\n");
    return;
}

// Use a real discovered application: Testbench's fresh config-cache bootstrap
// does not carry getPackageProviders() into its separate application instance.
if (Artisan::call('config:cache') !== 0) {
    throw new RuntimeException('The installed package could not cache unpublished defaults.');
}

try {
    $cached = require $app->getCachedConfigPath();
    if (($cached['resilient-storage']['queue']['connection'] ?? null) !== 'resilient-storage'
        || ($cached['queue']['connections']['resilient-storage']['retry_after'] ?? null) !== 1200
        || is_file($applicationRoot.'/config/resilient-storage.php')) {
        throw new RuntimeException('Cached native defaults must include the owned queue without published configuration.');
    }
    $process = new Symfony\Component\Process\Process([PHP_BINARY, 'artisan', 'config:cache'], $applicationRoot, [
        'RESILIENT_STORAGE_RECOVERY_THRESHOLD' => '7',
    ]);
    $process->mustRun();
    (new Symfony\Component\Process\Process([PHP_BINARY, __FILE__, $applicationRoot], $applicationRoot))->mustRun();
} finally {
    Artisan::call('config:clear');
}

fwrite(STDOUT, "Blank Laravel application installation and unpublished config cache passed.\n");
