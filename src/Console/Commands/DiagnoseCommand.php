<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Carbon\CarbonImmutable;
use Carbon\CarbonInterface;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneReplicationExecutor;
use Ephort\ResilientStorage\Support\ConfiguredLogicalDisks;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\RecoverySettings;
use Ephort\ResilientStorage\Support\SensitiveMessageSanitizer;
use Illuminate\Console\Command;
use Illuminate\Database\DatabaseManager;
use Illuminate\Database\QueryException;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Process;
use RuntimeException;
use Throwable;

final class DiagnoseCommand extends Command
{
    private const string MINIMUM_RCLONE_VERSION = '1.70.0';

    protected $signature = 'resilient-storage:diagnose {--no-probe : Skip live backend capability probes (database and local dependency checks still run)}';

    protected $description = 'Validate resilient-storage configuration, state, dependencies, and backend capabilities';

    public function handle(
        ConfiguredLogicalDisks $disks,
        FilesystemManager $filesystems,
        SensitiveMessageSanitizer $sanitizer,
    ): int {
        $logicalDisks = $disks->all();
        $diskConfigurations = config('filesystems.disks', []);
        $configuredDisks = array_keys(array_filter(
            is_array($diskConfigurations) ? $diskConfigurations : [],
            fn (mixed $configuration, mixed $name): bool => is_string($name) && is_array($configuration),
            ARRAY_FILTER_USE_BOTH,
        ));
        $failures = [];
        $physicalDisks = [];
        $probe = null;

        try {
            $settings = RecoverySettings::validated();
            $this->line('Recovery policy (monitor every minute):');
            foreach ($settings as $key => $value) {
                $this->line("health.{$key}={$value}");
            }
        } catch (InvalidStorageConfigurationException $failure) {
            $this->components->error($failure->getMessage());

            return self::FAILURE;
        }

        if (! $this->option('no-probe')) {
            $this->components->warn('Live diagnostics create, read, and delete temporary probe objects on physical backends. Use --no-probe to skip these capability probes.');
        }

        if ($logicalDisks === []) {
            $failures[] = 'No resilient logical disks are configured. Add a resilient disk to config/filesystems.php; see docs/installation.md.';
        }

        try {
            $this->assertTimeoutsAreOrdered();
        } catch (Throwable $failure) {
            $failures[] = $failure->getMessage();
        }

        try {
            $this->assertLockStoreIsShared();
        } catch (Throwable $failure) {
            $failures[] = $failure->getMessage();
        }

        try {
            $executor = app(ReplicationExecutor::class);
            if (! $this->option('no-probe')) {
                $probe = app(StorageHealthProbe::class);
            }

            if ($executor instanceof RcloneReplicationExecutor) {
                $result = Process::timeout(10)->run(['rclone', 'version']);

                if (! $result->successful()) {
                    throw new RuntimeException('The default replication executor requires a working rclone executable. Install rclone on this host and make it available on the application/worker PATH.');
                }

                if (preg_match('/^rclone v(\d+\.\d+\.\d+)/m', $result->output(), $matches) !== 1
                    || version_compare($matches[1], self::MINIMUM_RCLONE_VERSION, '<')) {
                    throw new RuntimeException(
                        'The default replication executor requires rclone '.self::MINIMUM_RCLONE_VERSION.' or newer. Upgrade rclone on this host and each worker.',
                    );
                }
            }
        } catch (Throwable $failure) {
            $failures[] = $failure->getMessage();
        }

        foreach ($logicalDisks as $logicalDisk) {
            try {
                $mapping = LogicalDiskMapping::fromConfig($logicalDisk);
                $this->assertSchemaIsInstalled();
                $state = FailoverState::query()->where('logical_disk', $logicalDisk)->first();
                if ($state === null) {
                    $failures[] = "Logical disk [{$logicalDisk}] is not initialized. Run: php artisan resilient-storage:initialize --disk={$logicalDisk}";

                    continue;
                }
                if ($state->preferred_backend !== $mapping->preferredBackend
                    || ! AdoptionLayout::matchesNamespace($logicalDisk, $state->adopted_namespace ?? null)
                    || $state->fallback_backend !== $mapping->fallbackBackend) {
                    throw new RuntimeException("Durable mapping for [{$logicalDisk}] does not match configuration.");
                }
                $physicalDisks = [...$physicalDisks, $mapping->preferredBackend, $mapping->fallbackBackend];

                if ($state->fallback_ready && ($state->last_verified_epoch === null || $state->last_verified_at === null)) {
                    throw new RuntimeException("Fallback readiness for [{$logicalDisk}] has no recorded verification.");
                }

                $this->reportRecovery($state, $settings['max_probe_gap_seconds']);
                $filesystems->disk($logicalDisk);
                $this->components->info("Configuration and initialized state checked for [{$logicalDisk}].");

                if ($state->isAdopting()) {
                    $this->components->warn("Adoption holds the write freeze for [{$logicalDisk}]. Check resilient-storage:adoption-status {$logicalDisk}");
                } elseif (! $state->fallback_ready) {
                    $this->components->warn("Fallback for [{$logicalDisk}] is not verified ready. Complete replication/onboarding, then run: php artisan resilient-storage:verify {$logicalDisk}");
                }
            } catch (QueryException) {
                $failures[] = 'Database check failed. Check the configured MySQL connection and run php artisan migrate after resilient-storage:install.';
            } catch (Throwable $failure) {
                $failures[] = $failure->getMessage();
            }
        }

        if ($probe instanceof StorageHealthProbe) {
            foreach (array_unique($physicalDisks) as $physicalDisk) {
                try {
                    $result = $probe->probe($physicalDisk);

                    if (! $result->healthy) {
                        throw new RuntimeException("Capability probe failed for physical disk [{$physicalDisk}]: {$result->message}");
                    }
                } catch (Throwable $failure) {
                    $failures[] = $failure->getMessage();
                }
            }
        }

        try {
            $this->assertSpoolIsUsable();
        } catch (Throwable $failure) {
            $failures[] = $failure->getMessage();
        }

        if ($failures !== []) {
            foreach (array_unique($failures) as $failure) {
                $this->components->error($sanitizer->forDisks(
                    message: $failure,
                    physicalDisks: $configuredDisks,
                    fallback: 'A resilient-storage diagnostic failed.',
                ));
            }

            return self::FAILURE;
        }

        $this->components->info('Resilient-storage diagnostics passed.');
        $this->components->warn('This does not prove workers or schedules are running, application URL/access behavior, or fallback readiness. Verify those before activation.');

        if ($this->option('no-probe')) {
            $this->line('Backend capability probes were skipped; run resilient-storage:diagnose to test live backend access.');
        }

        return self::SUCCESS;
    }

    private function reportRecovery(FailoverState $state, int $maxGap): void
    {
        $now = CarbonImmutable::now();
        $disk = $state->logical_disk;
        $pending = ReplicationOperation::query()
            ->where('logical_disk', $disk)
            ->where('status', ReplicationStatus::Pending)
            ->toBase()
            ->selectRaw('COUNT(*) AS total, MIN(created_at) AS oldest')
            ->first();
        $total = $pending->total ?? throw new RuntimeException("Unable to read replication backlog for [{$disk}].");
        $oldest = $pending->oldest ?? null;
        $age = is_string($oldest)
            ? max(0, $now->getTimestamp() - CarbonImmutable::parse($oldest)->getTimestamp()).'s'
            : 'n/a';
        $this->line("Backlog [{$disk}]: pending={$total}, oldest pending age={$age}.");
        $checkpoint = $state->recovery_checkpoint;
        if ($checkpoint !== null && $checkpoint['epoch'] === $state->epoch) {
            $this->line("Failback verification [{$disk}]: checked={$checkpoint['count']}.");
        }

        foreach (BackendRole::cases() as $backend) {
            $role = $backend->value;
            $suspended = $state->getAttribute("{$role}_suspended") ? 'yes' : 'no';
            $lastProbe = $state->getAttribute("{$role}_last_probe_at");
            $successes = $state->getAttribute("{$role}_probe_successes");
            $limit = $state->getAttribute("{$role}_catch_up_limit") ?? 'n/a';
            $this->line("[{$disk}:{$role}] suspended={$suspended}, probe successes={$successes}, catch-up limit={$limit}");
            $since = $state->getAttribute("{$role}_suspended_at");
            if ($since instanceof CarbonInterface) {
                $this->components->warn("Replication waiting on [{$disk}:{$role}] since {$since->toIso8601String()}.");
            }
            if (! $lastProbe instanceof CarbonInterface || $lastProbe->gt($now) || $lastProbe->lt($now->subSeconds($maxGap))) {
                $this->components->warn("Stale monitoring [{$disk}:{$role}]: no probe within {$maxGap}s. Check the scheduler and health workers.");
            }
        }
    }

    private function assertSchemaIsInstalled(): void
    {
        $name = config('resilient-storage.database.connection');
        $connection = app(DatabaseManager::class)->connection(is_string($name) && $name !== '' ? $name : null);
        $tables = config('resilient-storage.database.tables');

        if (! is_array($tables) || $tables === []) {
            throw new RuntimeException('Configure resilient-storage.database.tables before running diagnostics.');
        }

        foreach ($tables as $table) {
            if (! is_string($table) || $table === '' || ! $connection->getSchemaBuilder()->hasTable($table)) {
                throw new RuntimeException('Package schema is missing. Run php artisan resilient-storage:install, review the migrations, then run php artisan migrate.');
            }
        }
    }

    private function assertSpoolIsUsable(): void
    {
        $path = config('resilient-storage.spool.path');
        $requiredBytes = config('resilient-storage.spool.max_object_size');

        if (! is_string($path) || $path === '' || ! is_dir($path) || ! is_writable($path)) {
            throw new RuntimeException('The resilient-storage spool directory must exist and be writable. Run php artisan resilient-storage:install and check application/worker permissions.');
        }

        $availableBytes = disk_free_space($path);

        if (! is_int($requiredBytes) || $requiredBytes <= 0
            || $availableBytes === false || $availableBytes < $requiredBytes) {
            throw new RuntimeException('The resilient-storage spool directory lacks capacity for one maximum-size object. Free disk space or review resilient-storage.spool.max_object_size.');
        }
    }

    private function assertTimeoutsAreOrdered(): void
    {
        $process = config('resilient-storage.timeouts.process');
        $job = config('resilient-storage.timeouts.job');
        $healthJob = config('resilient-storage.timeouts.health_job');
        $lease = config('resilient-storage.timeouts.lease');
        $lockWait = config('resilient-storage.locks.wait_seconds');
        $lockTtl = config('resilient-storage.locks.ttl_seconds');

        if (! is_int($process) || $process <= 0
            || ! is_int($job) || $job <= 0
            || ! is_int($healthJob) || $healthJob <= 0
            || ! is_int($lease) || $lease <= 0
            || ! is_int($lockWait) || $lockWait < 0
            || ! is_int($lockTtl) || $lockTtl <= 0
            || $process + $lockWait >= $job
            || 2 * $process >= $healthJob
            || $process + $lockWait >= $lease
            || $lease >= $lockTtl) {
            throw new RuntimeException(
                'Storage timeouts must satisfy process timeout + lock wait < job and lease timeouts, two process timeouts < health-job timeout, and lease timeout < lock TTL. Review resilient-storage.timeouts and locks; see docs/installation.md for matching worker settings.',
            );
        }

        $replicationConnection = $this->configuredQueueConnection('resilient-storage.queue.connection')
            ?? $this->configuredQueueConnection('queue.default');
        $healthConnection = $this->configuredQueueConnection('resilient-storage.queue.health_connection')
            ?? $replicationConnection;

        $this->assertQueueRetryAfter($replicationConnection, $job, 'replication');
        $this->assertQueueRetryAfter($healthConnection, $healthJob, 'health');
    }

    private function assertLockStoreIsShared(): void
    {
        $store = config('resilient-storage.locks.store');
        $store = is_string($store) && $store !== '' ? $store : config('cache.default');
        $configuration = is_string($store) ? config("cache.stores.{$store}") : null;
        $driver = is_array($configuration) ? ($configuration['driver'] ?? null) : null;
        $shared = config('resilient-storage.locks.shared');
        $sharedDrivers = ['database', 'dynamodb', 'memcached', 'redis'];

        if ($shared !== true || ! in_array($driver, $sharedDrivers, true)) {
            throw new RuntimeException(
                'The resilient lock store must use a supported shared driver and be explicitly declared shared across application processes. Set RESILIENT_STORAGE_LOCK_STORE and verify every process shares it before setting RESILIENT_STORAGE_LOCK_STORE_SHARED=true.',
            );
        }

        if ($driver === 'database') {
            $connection = $configuration['connection'] ?? config('database.default');
            $database = is_string($connection) ? config("database.connections.{$connection}") : null;

            if (! is_array($database) || ($database['driver'] ?? null) !== 'mysql') {
                throw new RuntimeException('The resilient database lock store must use a shared MySQL connection.');
            }
        }
    }

    private function configuredQueueConnection(string $configurationKey): ?string
    {
        $connection = config($configurationKey);

        return is_string($connection) && $connection !== '' ? $connection : null;
    }

    private function assertQueueRetryAfter(?string $connection, int $jobTimeout, string $queue): void
    {
        if ($connection === null) {
            return;
        }

        $configuration = config("queue.connections.{$connection}");

        if (! is_array($configuration) || ($configuration['driver'] ?? null) !== 'redis') {
            return;
        }

        $retryAfter = $configuration['retry_after'] ?? null;

        if (! is_int($retryAfter) || $retryAfter <= $jobTimeout) {
            throw new RuntimeException(
                "The {$queue} Redis queue [{$connection}] retry_after must exceed its {$jobTimeout}-second job timeout. Set queue.connections.{$connection}.retry_after above the worker timeout too; see docs/installation.md.",
            );
        }
    }
}
