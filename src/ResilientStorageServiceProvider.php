<?php

namespace Ephort\ResilientStorage;

use Ephort\ResilientStorage\Console\Commands\AdoptCommand;
use Ephort\ResilientStorage\Console\Commands\AdoptionStatusCommand;
use Ephort\ResilientStorage\Console\Commands\DiagnoseCommand;
use Ephort\ResilientStorage\Console\Commands\InitializeCommand;
use Ephort\ResilientStorage\Console\Commands\InstallCommand;
use Ephort\ResilientStorage\Console\Commands\MonitorCommand;
use Ephort\ResilientStorage\Console\Commands\PruneCommand;
use Ephort\ResilientStorage\Console\Commands\PruneTemporaryFilesCommand;
use Ephort\ResilientStorage\Console\Commands\SweepCommand;
use Ephort\ResilientStorage\Console\Commands\VerifyCommand;
use Ephort\ResilientStorage\Console\Commands\WorkCommand;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Filesystem\ResilientFilesystemAdapter;
use Ephort\ResilientStorage\Filesystem\StorageCoordinator;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Ephort\ResilientStorage\Health\FilesystemStorageHealthProbe;
use Ephort\ResilientStorage\Replication\RcloneReplicationExecutor;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Ephort\ResilientStorage\Support\RecoverySettings;
use Ephort\ResilientStorage\Support\RuntimeBootstrap;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Config\Repository;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Database\DatabaseManager;
use Illuminate\Filesystem\FilesystemAdapter as LaravelFilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Foundation\Console\AboutCommand;
use Illuminate\Support\ServiceProvider;
use League\Flysystem\Filesystem;

final class ResilientStorageServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->replaceConfigRecursivelyFrom(
            dirname(__DIR__).'/config/resilient-storage.php',
            'resilient-storage',
        );

        // Laravel skips package config merges when loading a cached configuration.
        $config = $this->app->make(Repository::class);
        $tables = $config->get('resilient-storage.database.tables');
        if (is_array($tables)) {
            $config->set('resilient-storage.database.tables', $tables + [
                'adoptions' => 'resilient_storage_adoptions',
                'adoption_items' => 'resilient_storage_adoption_items',
            ]);
        }
        $health = $config->get('resilient-storage.health', []);
        if (is_array($health)) {
            $config->set('resilient-storage.health', $health + RecoverySettings::DEFAULTS);
        }

        $this->app->beforeResolving(StorageStateManager::class, RecoverySettings::validated(...));
        $this->app->beforeResolving(ReplicationOutbox::class, RecoverySettings::validated(...));

        $this->app->bind(ReplicationExecutor::class, function (Application $app): ReplicationExecutor {
            $implementation = config('resilient-storage.executor');

            if ($implementation !== null && (! is_string($implementation) || $implementation === '')) {
                throw new InvalidStorageConfigurationException('The configured replication executor must be a non-empty class name.');
            }

            $executor = $implementation === null
                ? $app->make(RcloneReplicationExecutor::class)
                : $app->make($implementation);

            if (! $executor instanceof ReplicationExecutor) {
                throw new InvalidStorageConfigurationException('The configured replication executor must implement ReplicationExecutor.');
            }

            return $executor;
        });
        $this->app->bind(StorageHealthProbe::class, function (Application $app): StorageHealthProbe {
            $implementation = config('resilient-storage.health.probe');

            if ($implementation !== null && (! is_string($implementation) || $implementation === '')) {
                throw new InvalidStorageConfigurationException('The configured health probe must be a non-empty class name.');
            }
            $probe = $implementation === null
                ? $app->make(FilesystemStorageHealthProbe::class)
                : $app->make($implementation);

            if (! $probe instanceof StorageHealthProbe) {
                throw new InvalidStorageConfigurationException('The configured health probe must implement StorageHealthProbe.');
            }

            return $probe;
        });
    }

    public function boot(): void
    {
        $this->registerFilesystemDriver();

        $this->publishes([
            dirname(__DIR__).'/config/resilient-storage.php' => config_path('resilient-storage.php'),
        ], 'resilient-storage-config');

        $this->registerMigrationPublishing();
        $this->loadMigrationsFrom(dirname(__DIR__).'/database/migrations');
        $this->app->make(RuntimeBootstrap::class)->registerQueue();
        $this->callAfterResolving(Schedule::class, function (Schedule $schedule): void {
            $this->app->make(RuntimeBootstrap::class)->registerSchedule($schedule);
        });

        if ($this->app->runningInConsole()) {
            $this->commands([
                AdoptCommand::class,
                AdoptionStatusCommand::class,
                InstallCommand::class,
                InitializeCommand::class,
                MonitorCommand::class,
                SweepCommand::class,
                VerifyCommand::class,
                PruneCommand::class,
                PruneTemporaryFilesCommand::class,
                DiagnoseCommand::class,
                WorkCommand::class,
            ]);
        }

        if (class_exists(AboutCommand::class)) {
            AboutCommand::add('Ephort Resilient Storage', fn (): array => [
                'Configuration' => 'resilient-storage.php',
            ]);
        }
    }

    private function registerFilesystemDriver(): void
    {
        $manager = $this->app->make(FilesystemManager::class);
        $validatePhysicalDisk = $this->validatePhysicalDisk(...);
        $validateVisibilityCompatibility = $this->validateVisibilityCompatibility(...);
        $validateLockStore = $this->validateLockStore(...);
        $validateDatabase = $this->validateDatabase(...);
        $isValidPublicUrl = $this->isValidPublicUrl(...);

        $manager->extend('resilient', function (Application $app, array $configuration) use ($validatePhysicalDisk, $validateVisibilityCompatibility, $validateLockStore, $validateDatabase, $isValidPublicUrl): LaravelFilesystemAdapter {
            $logicalDisk = $configuration['name'] ?? null;

            if (! is_string($logicalDisk) || $logicalDisk === '') {
                throw new InvalidStorageConfigurationException('A resilient disk requires its logical disk name in the [name] option.');
            }

            $namedConfiguration = config("filesystems.disks.{$logicalDisk}");

            if (! is_array($namedConfiguration)
                || array_intersect_key($namedConfiguration, array_flip(['name', 'driver', 'preferred', 'fallback']))
                    !== array_intersect_key($configuration, array_flip(['name', 'driver', 'preferred', 'fallback']))) {
                throw new InvalidStorageConfigurationException("Resilient disk identity [{$logicalDisk}] does not match its named configuration.");
            }

            $mapping = LogicalDiskMapping::fromConfig($logicalDisk);
            $url = $configuration['url'] ?? null;

            if ($url !== null && ! $isValidPublicUrl($url)) {
                throw new InvalidStorageConfigurationException("Resilient disk [{$logicalDisk}] has an invalid public URL.");
            }

            $validatePhysicalDisk($mapping->preferredBackend);
            $validatePhysicalDisk($mapping->fallbackBackend);
            $validateVisibilityCompatibility($mapping);
            $validateLockStore($app);
            $validateDatabase($app);

            $backends = $app->make(PhysicalDiskFactory::class);
            $preferred = $backends->disk($mapping->preferredBackend);
            $fallback = $backends->disk($mapping->fallbackBackend);

            $states = $app->make(StorageStateManager::class);
            $states->initialize($mapping);
            $spool = $app->make(TemporaryStreamSpool::class);
            $coordinator = new StorageCoordinator(
                mapping: $mapping,
                preferred: $preferred->getAdapter(),
                fallback: $fallback->getAdapter(),
                states: $states,
                outbox: $app->make(ReplicationOutbox::class),
                failures: $app->make(BackendFailureClassifier::class),
                spool: $spool,
                cache: $app->make(CacheFactory::class),
                jobs: $app->make(StorageJobDispatcher::class),
                visibilityConfiguration: $app->make(BackendVisibilityConfiguration::class),
                events: $app->make('events'),
            );
            $adapter = new ResilientFilesystemAdapter(
                coordinator: $coordinator,
                spool: $spool,
                publicUrl: $url,
            );

            return new LaravelFilesystemAdapter(
                new Filesystem($adapter, $configuration),
                $adapter,
                $configuration,
            );
        });
    }

    private function validatePhysicalDisk(string $disk): void
    {
        $configuration = $this->app->make(PhysicalDiskFactory::class)->configuration($disk);

        if (($configuration['throw'] ?? false) !== true) {
            throw new InvalidStorageConfigurationException("Physical disk [{$disk}] must set [throw] to true.");
        }

        $this->validatePhysicalTimeout($disk, $configuration);
    }

    private function validateVisibilityCompatibility(LogicalDiskMapping $mapping): void
    {
        $visibility = new BackendVisibilityConfiguration;
        $policies = [];

        foreach ([$mapping->preferredBackend, $mapping->fallbackBackend] as $backend) {
            $configuration = config("filesystems.disks.{$backend}");

            if (is_array($configuration)
                && ($configuration['driver'] ?? null) === 's3'
                && $visibility->forDisk($backend) === VisibilityStrategy::BucketPolicyManaged) {
                $policies[$backend] = $visibility->bucketPolicyVisibility($backend);
            }
        }

        if (count(array_unique($policies)) > 1) {
            throw new InvalidStorageConfigurationException(
                "Resilient disk [{$mapping->logicalDisk}] has incompatible bucket-policy visibility across its physical backends.",
            );
        }
    }

    /** @param array<string, mixed> $configuration */
    private function validatePhysicalTimeout(string $disk, array $configuration): void
    {
        $driver = $configuration['driver'] ?? null;
        $standbyTimeout = config('resilient-storage.standby.timeout');
        $operationTimeout = config('resilient-storage.timeouts.operation');
        $lockTtl = config('resilient-storage.locks.ttl_seconds');

        if (! is_int($standbyTimeout) || $standbyTimeout <= 0
            || ! is_int($operationTimeout) || $operationTimeout < (2 * $standbyTimeout)
            || ! is_int($lockTtl) || $operationTimeout + $standbyTimeout >= $lockTtl) {
            throw new InvalidStorageConfigurationException('Storage deadlines must be positive and complete before the mutation lock expires.');
        }

        if ($driver !== 's3' && $this->app->make(ReplicationExecutor::class) instanceof RcloneReplicationExecutor) {
            throw new InvalidStorageConfigurationException(
                "Physical disk [{$disk}] requires a custom replication executor because the default executor supports only S3.",
            );
        }

        if ($driver === 'local') {
            return;
        }

        if ($driver === 's3') {
            $http = $configuration['http'] ?? null;
            $timeout = is_array($http) ? ($http['timeout'] ?? null) : null;
            $connectTimeout = is_array($http) ? ($http['connect_timeout'] ?? null) : null;

            if (! is_numeric($timeout) || (float) $timeout <= 0 || (float) $timeout > $standbyTimeout
                || ! is_numeric($connectTimeout) || (float) $connectTimeout <= 0 || (float) $connectTimeout > $standbyTimeout) {
                throw new InvalidStorageConfigurationException(
                    "S3 disk [{$disk}] must configure HTTP timeout and connect_timeout no greater than the standby timeout.",
                );
            }

            (new BackendVisibilityConfiguration)->forDisk($disk);

            if (($configuration['retries'] ?? null) !== 0) {
                throw new InvalidStorageConfigurationException(
                    "S3 disk [{$disk}] must disable AWS SDK retries so physical operation deadlines remain bounded.",
                );
            }

            return;
        }

        $customTimeout = $configuration['resilient_timeout_seconds'] ?? null;

        if (($configuration['resilient_timeout_enforced'] ?? false) !== true
            || ! is_numeric($customTimeout) || (float) $customTimeout <= 0 || (float) $customTimeout > $standbyTimeout) {
            throw new InvalidStorageConfigurationException(
                "Physical disk [{$disk}] must declare and configure an enforced whole-operation timeout no greater than the standby timeout.",
            );
        }
    }

    private function validateLockStore(Application $app): void
    {
        $store = config('resilient-storage.locks.store');

        if ($store !== null && (! is_string($store) || $store === '')) {
            throw new InvalidStorageConfigurationException('The resilient lock store must be null or a non-empty string.');
        }

        $cache = $app->make(CacheFactory::class)->store($store);

        if (! $cache instanceof CacheRepository || ! $cache->getStore() instanceof LockProvider) {
            throw new InvalidStorageConfigurationException('The configured cache store must support atomic locks.');
        }
    }

    private function validateDatabase(Application $app): void
    {
        $name = config('resilient-storage.database.connection');
        $connection = $app->make(DatabaseManager::class)->connection(
            is_string($name) && $name !== '' ? $name : null,
        );

        if ($connection->getDriverName() !== 'mysql') {
            throw new InvalidStorageConfigurationException('The resilient filesystem driver requires a MySQL database connection.');
        }

        $tables = config('resilient-storage.database.tables');

        if (! is_array($tables) || $tables === []) {
            throw new InvalidStorageConfigurationException('The resilient storage database tables must be configured.');
        }

        foreach ($tables as $table) {
            if (! is_string($table) || $table === '' || ! $connection->getSchemaBuilder()->hasTable($table)) {
                throw new InvalidStorageConfigurationException('The resilient storage database migrations must be installed before resolving the driver.');
            }

            $engine = $connection->selectOne(
                'select ENGINE as engine from information_schema.TABLES where TABLE_SCHEMA = ? and TABLE_NAME = ?',
                [$connection->getDatabaseName(), $table],
            );

            if (! is_object($engine) || ($engine->engine ?? null) !== 'InnoDB') {
                throw new InvalidStorageConfigurationException("Resilient storage table [{$table}] must use InnoDB.");
            }
        }
    }

    private function isValidPublicUrl(mixed $url): bool
    {
        if (! is_string($url) || filter_var($url, FILTER_VALIDATE_URL) === false) {
            return false;
        }

        $parts = parse_url($url);

        return is_array($parts)
            && in_array($parts['scheme'] ?? null, ['http', 'https'], true)
            && ! isset($parts['user'])
            && ! isset($parts['pass'])
            && ! isset($parts['query'])
            && ! isset($parts['fragment']);
    }

    private function registerMigrationPublishing(): void
    {
        $config = $this->app->make(Repository::class);
        $updateDates = $config->get('database.migrations.update_date_on_publish', false);

        // Stable names make repeated publication safe and keep released migrations immutable.
        $config->set('database.migrations.update_date_on_publish', false);

        try {
            $this->publishesMigrations([
                dirname(__DIR__).'/database/migrations' => database_path('migrations'),
            ], 'resilient-storage-migrations');
        } finally {
            $config->set('database.migrations.update_date_on_publish', $updateDates);
        }
    }
}
