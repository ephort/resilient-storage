<?php

use Ephort\ResilientStorage\Support\RuntimeBootstrap;
use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

it('migrates package state without published resources and does not rerun canonical migrations', function (): void {
    // Arrange
    expect(is_file(config_path('resilient-storage.php')))->toBeFalse();

    // Act
    $this->artisan('migrate:fresh')->assertSuccessful();
    $first = DB::table('migrations')->where('migration', 'like', '%resilient_storage%')->count();
    $this->artisan('migrate')->assertSuccessful();

    // Assert
    expect($first)->toBe(8)
        ->and(DB::table('migrations')->where('migration', 'like', '%resilient_storage%')->count())->toBe($first);
    foreach (config('resilient-storage.database.tables') as $table) {
        expect(Schema::hasTable($table))->toBeTrue();
    }

    // Act: rollback also discovers the package-owned files.
    $this->artisan('migrate:rollback')->assertSuccessful();

    // Assert
    foreach (config('resilient-storage.database.tables') as $table) {
        expect(Schema::hasTable($table))->toBeFalse();
    }
});

it('owns an isolated queue without changing business queue configuration', function (): void {
    // Arrange
    $default = config('queue.default');
    $redis = config('queue.connections.redis');

    // Act
    $connection = config('queue.connections.resilient-storage');

    // Assert
    expect($connection['driver'])->toBe('redis')
        ->and($connection['retry_after'])->toBe(1200)
        ->and(config('queue.default'))->toBe($default)
        ->and(config('queue.connections.redis'))->toBe($redis)
        ->and(config('resilient-storage.queue.connection'))->toBe('resilient-storage');
});

it('preserves application overrides of its queue connection', function (): void {
    // Arrange
    $custom = ['driver' => 'redis', 'connection' => 'storage', 'retry_after' => 1800];
    config()->set('queue.connections.resilient-storage', $custom);

    // Act
    app(RuntimeBootstrap::class)->registerQueue();

    // Assert
    expect(config('queue.connections.resilient-storage'))->toBe($custom);
});

it('registers no maintenance by default and adds it only when opted in', function (): void {
    // Arrange
    $schedule = app(Schedule::class);
    expect($schedule->events())->toBe([]);
    config()->set('resilient-storage.maintenance.enabled', true);

    // Act
    app(RuntimeBootstrap::class)->registerSchedule($schedule);

    // Assert
    expect($schedule->events())->toHaveCount(4);
    foreach ($schedule->events() as $event) {
        expect($event->withoutOverlapping)->toBeTrue()
            ->and($event->onOneServer)->toBeTrue();
    }
});

it('registers opted in maintenance through the provider when Laravel resolves its scheduler', function (): void {
    // Arrange
    config()->set('resilient-storage.maintenance.enabled', true);

    // Act
    $schedule = app(Schedule::class);

    // Assert
    expect($schedule->events())->toHaveCount(4);
});

it('runs Laravel workers with package owned budgets', function (string $role, string $queue, int $timeout): void {
    // Arrange
    $received = null;
    Artisan::command('queue:work {connection} {--queue=} {--timeout=} {--tries=} {--once} {--stop-when-empty}', function () use (&$received): void {
        $received = [$this->argument('connection'), $this->option('queue'), $this->option('timeout'), $this->option('tries'), $this->option('once')];
    });

    // Act
    $this->artisan('resilient-storage:work', ['--role' => $role, '--once' => true])->assertSuccessful();

    // Assert
    expect($received)->toBe(['resilient-storage', $queue, $timeout, 5, true]);
})->with([
    ['replication', 'storage-replication', 340],
    ['health', 'storage-health', 1030],
]);

it('rejects unsafe worker settings without connecting to Redis', function (): void {
    // Arrange
    config()->set('queue.connections.resilient-storage.retry_after', 60);

    // Act / Assert
    $this->artisan('resilient-storage:work', ['--once' => true])
        ->expectsOutputToContain('retry_after above the worker timeout')
        ->assertFailed();
    $this->artisan('resilient-storage:work', ['--role' => 'unknown'])
        ->expectsOutputToContain('Invalid storage worker configuration')
        ->assertFailed();
});
