<?php

use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Redis;

final class NativeWorkerProbe implements ShouldQueue
{
    public function handle(): void
    {
        Redis::connection()->set('native-worker-processed', 'yes');
    }
}

it('processes real Redis jobs through the package worker without application queue configuration', function (string $role, string $queue): void {
    if (getenv('RUN_REDIS_INTEGRATION') !== '1' || ! class_exists('Redis')) {
        $this->markTestSkipped('Set RUN_REDIS_INTEGRATION=1 with ext-redis to test native workers.');
    }

    // Arrange: a unique namespace; never flush a shared Redis database.
    config()->set([
        'database.redis.client' => 'phpredis',
        'database.redis.options.prefix' => 'native-worker-test-'.bin2hex(random_bytes(6)).':',
        'database.redis.default.host' => getenv('REDIS_HOST') ?: '127.0.0.1',
        'database.redis.default.port' => (int) (getenv('REDIS_PORT') ?: 6379),
    ]);
    Queue::connection('resilient-storage')->push(new NativeWorkerProbe, '', $queue);

    try {
        // Act
        $this->artisan('resilient-storage:work', ['--role' => $role, '--once' => true])->assertSuccessful();

        // Assert
        expect(Redis::connection()->get('native-worker-processed'))->toBe('yes')
            ->and(Queue::connection('resilient-storage')->size($queue))->toBe(0);
    } finally {
        Redis::connection()->del('native-worker-processed', 'queues:'.$queue, 'queues:'.$queue.':reserved', 'queues:'.$queue.':delayed', 'queues:'.$queue.':notify');
        Redis::purge('default');
    }
})->with([
    ['replication', 'storage-replication'],
    ['health', 'storage-health'],
]);
