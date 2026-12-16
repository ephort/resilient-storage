<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Jobs\InspectAdoptionItem;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Illuminate\Bus\Dispatcher;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\RedisQueue;
use Illuminate\Support\Facades\Bus;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set([
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'resilient-storage.spool.max_object_size' => 1024,
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    $this->coordinator = app(AdoptionCoordinator::class);
    $this->uuid = $this->coordinator->start('documents', FailoverState::sole()->epoch)->uuid;
    $this->item = AdoptionItem::create([
        'adoption_uuid' => $this->uuid,
        'path' => 'private/report.pdf',
        'path_hash' => hash('sha256', 'private/report.pdf'),
        'size' => 42,
        'etag' => '"opaque"',
    ]);
    config()->set([
        'resilient-storage.queue.connection' => 'storage-workers',
        'resilient-storage.queue.name' => 'storage',
        'resilient-storage.queue.sweep_batch_size' => 2,
        'resilient-storage.timeouts.job' => 123,
    ]);
});

it('queues one inspection with the claimed lease and no object path', function (): void {
    Bus::fake();
    $jobs = app(StorageJobDispatcher::class);

    expect($jobs->dispatchAdoption('documents', $this->uuid, $this->coordinator))->toBeTrue()
        ->and($jobs->dispatchAdoption('documents', $this->uuid, $this->coordinator))->toBeFalse();

    $item = $this->item->refresh();
    Bus::assertDispatchedTimes(InspectAdoptionItem::class, 1);
    Bus::assertDispatched(InspectAdoptionItem::class, function (InspectAdoptionItem $job) use ($item): bool {
        expect($job)->toBeInstanceOf(ShouldQueue::class)
            ->and($job->connection)->toBe('storage-workers')
            ->and($job->queue)->toBe('storage')
            ->and($job->timeout)->toBe(123)
            ->and($job->tries)->toBe(1)
            ->and($job->itemId)->toBe($item->id)
            ->and($job->token)->toBe($item->lease_token)
            ->and(serialize($job))->not->toContain($item->path);

        return true;
    });
});

it('leaves the item unclaimed when the shared Redis queue is full', function (): void {
    $redis = Mockery::mock();
    $redis->expects('set')->with('resilient-storage:dispatch:queues:storage', Mockery::any(), 'EX', 10, 'NX')->andReturn(true);
    $redis->expects('eval')->andReturn(1);
    $queue = Mockery::mock(RedisQueue::class);
    $queue->expects('getConnection')->andReturn($redis);
    $queue->expects('getQueue')->with('storage')->andReturn('queues:storage');
    $queue->expects('size')->with('storage')->andReturn(2);
    $queues = Mockery::mock(QueueFactory::class);
    $queues->expects('connection')->with('storage-workers')->andReturn($queue);
    $bus = Mockery::mock(Dispatcher::class);
    $bus->shouldNotReceive('dispatch');

    expect((new StorageJobDispatcher($bus, $queues))->dispatchAdoption('documents', $this->uuid, $this->coordinator))->toBeFalse()
        ->and($this->item->refresh()->status)->toBe('pending')
        ->and($this->item->lease_token)->toBeNull();
});
