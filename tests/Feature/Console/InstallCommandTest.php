<?php

use Ephort\ResilientStorage\ResilientStorageServiceProvider;
use Illuminate\Filesystem\Filesystem;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->installationRoot = sys_get_temp_dir().'/resilient-install-'.Str::uuid();
    $provider = app()->getProvider(ResilientStorageServiceProvider::class);
    $publish = new ReflectionMethod($provider, 'publishes');
    $publish->invoke($provider, [
        dirname(__DIR__, 3).'/config/resilient-storage.php' => $this->installationRoot.'/config/resilient-storage.php',
    ], 'resilient-storage-config');
    $publish->invoke($provider, [
        dirname(__DIR__, 3).'/database/migrations' => $this->installationRoot.'/database/migrations',
    ], 'resilient-storage-migrations');
    config()->set('resilient-storage.spool.path', $this->installationRoot.'/spool');
});

afterEach(function (): void {
    app(Filesystem::class)->deleteDirectory($this->installationRoot);
});

it('prepares the spool without copying resources, database work, or changing routing', function (): void {
    // Arrange
    $routing = config('filesystems');
    $failover = config('resilient-storage.automatic_failover');
    DB::connection()->enableQueryLog();

    // Act
    $this->artisan('resilient-storage:install')
        ->expectsOutputToContain('existing files preserved')
        ->expectsOutputToContain('No migrations executed')
        ->assertSuccessful();

    // Assert
    expect(is_file($this->installationRoot.'/config/resilient-storage.php'))->toBeFalse()
        ->and(glob($this->installationRoot.'/database/migrations/*.php'))->toBe([])
        ->and(is_writable($this->installationRoot.'/spool'))->toBeTrue()
        ->and(config('filesystems'))->toBe($routing)
        ->and(config('resilient-storage.automatic_failover'))->toBe($failover)
        ->and(DB::connection()->getQueryLog())->toBe([]);
});

it('preserves configuration and migrations on repeated installation', function (): void {
    // Arrange
    $this->artisan('vendor:publish', ['--tag' => 'resilient-storage-config'])->assertSuccessful();
    $this->artisan('vendor:publish', ['--tag' => 'resilient-storage-migrations'])->assertSuccessful();
    $config = $this->installationRoot.'/config/resilient-storage.php';
    $migration = glob($this->installationRoot.'/database/migrations/*.php')[0];
    file_put_contents($config, '<?php return ["application_owned" => true];');
    file_put_contents($migration, '<?php // preservation sentinel');

    // Act
    $this->artisan('resilient-storage:install')->assertSuccessful();

    // Assert
    expect(file_get_contents($config))->toBe('<?php return ["application_owned" => true];')
        ->and(file_get_contents($migration))->toBe('<?php // preservation sentinel')
        ->and(glob($this->installationRoot.'/database/migrations/*.php'))->toHaveCount(7);
});

it('fails clearly when the spool path is a file', function (): void {
    // Arrange
    app(Filesystem::class)->ensureDirectoryExists($this->installationRoot);
    file_put_contents($this->installationRoot.'/spool', 'not a directory');

    // Act & Assert
    $this->artisan('resilient-storage:install')
        ->expectsOutputToContain('Setup failed')
        ->assertFailed();
});

it('rejects a missing spool path without printing its value', function (): void {
    // Arrange
    config()->set('resilient-storage.spool.path', null);

    // Act & Assert
    $this->artisan('resilient-storage:install')
        ->expectsOutputToContain('Set resilient-storage.spool.path')
        ->assertFailed();
});
