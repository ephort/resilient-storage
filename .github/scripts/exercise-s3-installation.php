<?php

declare(strict_types=1);

use Illuminate\Contracts\Console\Kernel;
use Illuminate\Support\Facades\Process;

$applicationRoot = $argv[1] ?? null;

if (! is_string($applicationRoot) || ! is_file($applicationRoot.'/bootstrap/app.php')) {
    throw new InvalidArgumentException('A disposable Laravel application path is required.');
}

require $applicationRoot.'/vendor/autoload.php';
$app = require $applicationRoot.'/bootstrap/app.php';
$app->make(Kernel::class)->bootstrap();
$packageRoot = dirname(__DIR__, 2);

// Only the filesystem pair is added to this disposable application. No package,
// queue, scheduler, or Horizon file is copied or rewritten.
$filesystemsPath = $applicationRoot.'/config/filesystems.php';
$filesystemsSource = file_get_contents($filesystemsPath);
$filesystemsSource = preg_replace_callback(
    '/([\'"])disks\1\s*=>\s*\[/',
    static fn (array $match): string => $match[0]."\n        ...require ".var_export($packageRoot.'/examples/filesystems.php', true).",\n",
    $filesystemsSource,
    limit: 1,
    count: $insertions,
);
if ($insertions !== 1 || $filesystemsSource === null) {
    throw new RuntimeException('The blank filesystem configuration has no disks array to extend.');
}
file_put_contents($filesystemsPath, $filesystemsSource);

$environment = [
    'DB_CONNECTION' => 'mysql',
    'CACHE_STORE' => 'redis',
    'RESILIENT_STORAGE_LOCK_STORE' => 'redis',
    'RESILIENT_STORAGE_LOCK_STORE_SHARED' => 'true',
    'RESILIENT_STORAGE_STANDBY_ENABLED' => 'false', // Exercise real asynchronous replication.
    'RESILIENT_STORAGE_MAINTENANCE_ENABLED' => 'true',
    'RESILIENT_STORAGE_AUTOMATIC_FAILOVER' => 'false',
    'RESILIENT_STORAGE_AUTOMATIC_FAILBACK' => 'false',
];

foreach (['PRIMARY_S3' => 'SOURCE', 'FALLBACK_S3' => 'TARGET'] as $prefix => $bucket) {
    $environment += [
        $prefix.'_KEY' => getenv('S3_TEST_ACCESS_KEY') ?: 'resilient-test',
        $prefix.'_SECRET' => getenv('S3_TEST_SECRET_KEY') ?: 'resilient-test-secret',
        $prefix.'_REGION' => 'us-east-1',
        $prefix.'_BUCKET' => getenv('S3_TEST_'.$bucket.'_BUCKET') ?: 'resilient-'.strtolower($bucket),
        $prefix.'_ENDPOINT' => getenv('S3_TEST_'.$bucket.'_ENDPOINT') ?: (getenv('S3_TEST_ENDPOINT') ?: 'http://127.0.0.1:7070'),
        $prefix.'_PATH_STYLE' => 'true',
    ];
}

$preservedPaths = [
    $applicationRoot.'/.env',
    $applicationRoot.'/config/filesystems.php',
    $applicationRoot.'/config/queue.php',
    ...glob($applicationRoot.'/database/migrations/*.php'),
];
$beforeInstall = array_map(static fn (string $path): string => hash_file('sha256', $path), $preservedPaths);

foreach ([
    [PHP_BINARY, 'artisan', 'resilient-storage:install'],
    [PHP_BINARY, 'artisan', 'resilient-storage:install'],
    [PHP_BINARY, 'artisan', 'migrate', '--force', '--no-interaction'],
    [PHP_BINARY, 'artisan', 'config:cache'],
    [PHP_BINARY, 'artisan', 'resilient-storage:install'],
    [PHP_BINARY, 'artisan', 'resilient-storage:initialize', '--disk=documents'],
    [PHP_BINARY, 'artisan', 'resilient-storage:diagnose', '--no-probe'],
    [PHP_BINARY, 'artisan', 'resilient-storage:diagnose'],
    [PHP_BINARY, $packageRoot.'/.github/scripts/exercise-installed-storage.php', $applicationRoot],
] as $command) {
    $result = Process::path($applicationRoot)->env($environment)->timeout(180)->run($command);
    fwrite(STDOUT, $result->output());

    if (! $result->successful()) {
        // Disposable fixtures only; never run this script against a real application.
        fwrite(STDERR, $result->errorOutput());
        throw new RuntimeException('The documented S3 installation step failed: '.implode(' ', array_slice($command, 1)));
    }
}

if ($beforeInstall !== array_map(static fn (string $path): string => hash_file('sha256', $path), $preservedPaths)) {
    throw new RuntimeException('Repeated installation changed application configuration or migration files.');
}

if (is_file($applicationRoot.'/config/resilient-storage.php')
    || glob($applicationRoot.'/database/migrations/*resilient_storage*.php') !== []) {
    throw new RuntimeException('The minimal S3 installation must not publish package files.');
}

fwrite(STDOUT, "Documented S3 bootstrap passed with cached configuration, Redis workers, and rclone.\n");
