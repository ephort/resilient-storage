<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Events\StorageMaintenanceFailed;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Ephort\ResilientStorage\Support\StorageMutation;
use Ephort\ResilientStorage\Support\StorageSweep;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Redis;

beforeEach(function (): void {
    if (getenv('RUN_REDIS_INTEGRATION') !== '1' || ! class_exists('Redis')) {
        $this->markTestSkipped('Set RUN_REDIS_INTEGRATION=1 with ext-redis to run the Redis queue-loss test.');
    }

    $redisPrefix = 'resilient-storage-test-'.bin2hex(random_bytes(6)).':';
    config()->set([
        'database.redis.client' => 'phpredis',
        'database.redis.options.prefix' => $redisPrefix,
        'database.redis.default.host' => getenv('REDIS_HOST') ?: '127.0.0.1',
        'database.redis.default.port' => (int) (getenv('REDIS_PORT') ?: 6379),
        'queue.connections.storage-redis' => [
            'driver' => 'redis',
            'connection' => 'default',
            'queue' => 'unused-default',
            'retry_after' => 1200,
            'block_for' => null,
            'after_commit' => false,
        ],
        'resilient-storage.queue.connection' => 'storage-redis',
        'resilient-storage.queue.name' => 'storage-replication',
        'resilient-storage.queue.max_attempts' => 1,
        'queue.failed.driver' => null,
    ]);
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local'],
        'documents-fallback' => ['driver' => 'local'],
    ]);
    $this->migratePackageDatabase();
});

function pendingRedisMutation(CarbonImmutable $at, string $disk = 'documents'): StorageMutation
{
    $mapping = LogicalDiskMapping::fromConfig($disk);
    app(StorageStateManager::class)->initialize($mapping);
    setStorageTestNow($at);
    $outbox = app(ReplicationOutbox::class);
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'redis-loss.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: [],
        at: $at,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied($mutation->operationUuid, $mapping, $mapping->preferredBackend, $at);
    $outbox->markPending($mutation->operationUuid, null, $at);

    return $mutation;
}

it('keeps the last Redis slot for a lost delivery when a busy disk writes before the sweep', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.queue.sweep_batch_size' => 1,
        'filesystems.disks.photos' => ['driver' => 'resilient', 'preferred' => 'photos-primary', 'fallback' => 'photos-fallback'],
        'filesystems.disks.photos-primary' => ['driver' => 'local'],
        'filesystems.disks.photos-fallback' => ['driver' => 'local'],
    ]);
    $at = CarbonImmutable::parse('2026-09-15 10:00:00');
    $jobs = app(StorageJobDispatcher::class);
    $outbox = app(ReplicationOutbox::class);
    $queue = Queue::connection('storage-redis');

    try {
        $lost = pendingRedisMutation($at);
        expect($jobs->dispatchReplication($lost->operationUuid))->toBeTrue();
        $queue->clear('storage-replication');

        // The busy disk gets a turn while the lost delivery is still reserved.
        $first = pendingRedisMutation($at->addMinute(), 'photos');
        expect($jobs->dispatchReplication($first->operationUuid))->toBeTrue();
        $delivery = $queue->pop('storage-replication');
        $outbox->applyAndComplete($outbox->claim($first->operationUuid, CarbonImmutable::now()), static fn () => null);
        $delivery->delete();

        // Act
        $next = pendingRedisMutation($at->addHour(), 'photos');
        $immediate = $jobs->dispatchReplication($next->operationUuid);
        $sweep = app(StorageSweep::class)->run(CarbonImmutable::now(), 1);

        // Assert
        expect($immediate)->toBeFalse()
            ->and($sweep->replicationJobsDispatched)->toBe(1)
            ->and($queue->size('storage-replication'))->toBe(1)
            ->and(ReplicationOperation::query()->findOrFail($lost->operationUuid)->dispatch_until->isFuture())->toBeTrue()
            ->and(ReplicationOperation::query()->findOrFail($next->operationUuid)->dispatch_until)->toBeNull();
    } finally {
        $queue->clear('storage-replication');
        Redis::purge('default');
    }
});

it('bounds stopped-worker deliveries across reservation expiries and refills after Redis loss', function (): void {
    // Arrange
    config()->set('resilient-storage.queue.sweep_batch_size', 2);
    $at = CarbonImmutable::parse('2026-09-15 10:00:00');
    $mutation = pendingRedisMutation($at);
    $sweep = app(StorageSweep::class);
    $queue = 'queues:storage-replication';

    try {
        expect(app(StorageJobDispatcher::class)->dispatchReplication($mutation->operationUuid))->toBeTrue();

        // Act
        $dispatched = [];
        foreach (range(1, 5) as $hour) {
            setStorageTestNow($at->addHours($hour));
            $dispatched[] = $sweep->run(CarbonImmutable::now(), 100)->replicationJobsDispatched;
        }
        $depth = Redis::connection()->lLen($queue);
        Redis::connection()->del($queue);
        $replacement = $sweep->run(CarbonImmutable::now(), 100);

        // Assert
        expect($depth)->toBeGreaterThanOrEqual(1)->toBeLessThanOrEqual(2)
            ->and(array_sum($dispatched))->toBe($depth - 1)
            ->and($replacement->replicationJobsDispatched)->toBe(1)
            ->and(Redis::connection()->lLen($queue))->toBe(1)
            ->and(ReplicationOperation::query()->sole()->attempts)->toBe(0);
    } finally {
        Redis::connection()->del($queue, $queue.':reserved', $queue.':delayed', $queue.':notify');
        Redis::purge('default');
    }
});

it('recovers durable work after Redis loss or exhausted delivery without duplicate dispatch', function (bool $exhaust): void {
    // Arrange
    $at = CarbonImmutable::parse('2026-09-15 10:00:00');
    $mutation = pendingRedisMutation($at);
    $queue = 'queues:storage-replication';
    Redis::connection()->del($queue);
    app(StorageJobDispatcher::class)->dispatchReplication($mutation->operationUuid);
    expect(Redis::connection()->lLen($queue))->toBe(1);

    try {
        // Act
        if ($exhaust) {
            Event::fake([StorageReplicationPermanentlyFailed::class, StorageMaintenanceFailed::class]);
            Queue::connection('storage-redis')->pop('storage-replication')->release(0);
            $this->artisan('queue:work', ['connection' => 'storage-redis', '--queue' => 'storage-replication', '--once' => true]);
            Event::assertDispatched(StorageMaintenanceFailed::class);
            Event::assertNotDispatched(StorageReplicationPermanentlyFailed::class);
        } else {
            Redis::connection()->del($queue);
        }
        $sweep = app(StorageSweep::class);
        expect($sweep->run($at, 100)->replicationJobsDispatched)->toBe(0);
        setStorageTestNow($at->addHour());
        $result = $sweep->run(CarbonImmutable::now(), 100);

        // Assert
        $replacement = Queue::connection('storage-redis')->pop('storage-replication');
        $payload = $replacement?->payload();
        $command = is_array($payload) && isset($payload['data']['command'])
            ? unserialize($payload['data']['command'], ['allowed_classes' => [ReplicateStorageOperation::class]])
            : null;

        expect($replacement)->not->toBeNull()
            ->and($command)->toBeInstanceOf(ReplicateStorageOperation::class);

        if (! $command instanceof ReplicateStorageOperation) {
            throw new RuntimeException('The replacement queue payload did not contain a replication job.');
        }

        expect($command->operationUuid)->toBe($mutation->operationUuid)
            ->and(ReplicationOperation::query()->sole()->execution_failures)->toBe(0)
            ->and(ReplicationOperation::query()->findOrFail($mutation->operationUuid)->status)
            ->toBe(ReplicationStatus::Pending)
            ->and($result->replicationJobsDispatched)->toBe(1);
        $replacement?->delete();
    } finally {
        Redis::connection()->del($queue, $queue.':reserved', $queue.':delayed', $queue.':notify');
        Redis::purge('default');
    }
})->with([false, true]);
