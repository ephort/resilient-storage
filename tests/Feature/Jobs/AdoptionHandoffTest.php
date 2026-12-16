<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionInspector;
use Ephort\ResilientStorage\Adoption\AdoptionIntent;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Jobs\InspectAdoptionItem;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    $this->directory = sys_get_temp_dir().'/handoff-'.Str::uuid();
    config()->set([
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.queue.max_attempts' => 1,
        'resilient-storage.spool.path' => $this->directory,
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->executor = $this->mock(ReplicationExecutor::class);
    $this->executor->shouldNotReceive('copyObject', 'deleteObject');
    $client = $this->client = Mockery::mock();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($client);
    $this->mock(FilesystemManager::class)->allows('build')->andReturn($adapter);
    $client->shouldNotReceive('deleteObject');
    $client->allows('getApi')->andReturnSelf();
    foreach (['CopyObject' => 'CopySourceIfMatch', 'PutObject' => 'IfNoneMatch'] as $name => $member) {
        $operation = Mockery::mock();
        $client->allows('getOperation')->with($name)->andReturn($operation);
        $operation->allows('getInput')->andReturnSelf();
        $operation->allows('hasMember')->with($member)->andReturn(true);
    }
    $client->allows('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200]]));
    $client->allows('getObjectTagging')->andReturn(collect(['TagSet' => []]));
    $this->headers = ['ContentType' => 'text/plain', 'CacheControl' => 'private'];
    $this->objects = collect(['originals' => $this->headers + [
        'ETag' => '"src"', 'ContentLength' => 3, 'Metadata' => ['owner' => 'test'], 'Body' => 'abc',
    ]]);
    $this->events = collect();
    $client->expects('listObjectsV2')->with(['Bucket' => 'originals', 'Prefix' => 'files/', 'MaxKeys' => 500])
        ->andReturn(collect(['IsTruncated' => false, 'Contents' => [['Key' => 'files/doc', 'Size' => 3, 'ETag' => '"src"']]]));
    $client->expects('listObjectsV2')->with(['Bucket' => 'originals', 'Prefix' => 'files/', 'MaxKeys' => 500, 'StartAfter' => 'files/doc'])
        ->andReturn(collect(['IsTruncated' => false]));
    foreach (['originals' => 'files/doc', 'replicas' => 'doc'] as $bucket => $key) {
        $client->allows('listObjectsV2')->with(['Bucket' => $bucket, 'Prefix' => $key, 'MaxKeys' => 1])
            ->andReturnUsing(function () use ($bucket, $key) {
                $object = $this->objects->get($bucket);
                $this->events->push('find '.$bucket);

                return collect([
                    'Prefix' => $key, 'KeyCount' => (int) ($object !== null), 'IsTruncated' => false,
                    'Contents' => $object === null ? [] : [['Key' => $key, 'Size' => 3, 'ETag' => $object['ETag']]],
                ]);
            });
        foreach (['headObject', 'getObject'] as $method) {
            $client->allows($method)->with(Mockery::subset(['Bucket' => $bucket, 'Key' => $key]))
                ->andReturnUsing(function (array $request) use ($bucket, $method) {
                    $object = $this->objects->get($bucket);
                    expect($request['IfMatch'])->toBe($object['ETag']);
                    $result = collect($object)->except('Body');
                    if ($method === 'getObject') {
                        $this->events->push('read '.$bucket.' '.$object['ETag']);
                        $result->put('Body', Utils::streamFor($object['Body']));
                    }

                    return $result;
                });
        }
    }
    $this->runRecord = app(AdoptionCoordinator::class)->start('documents', FailoverState::sole()->epoch);
    $this->sweep = function (): void {
        $this->artisan('resilient-storage:sweep')->assertSuccessful();
    };
    $this->inspect = function (int $delivery): void {
        ($this->sweep)();
        Queue::assertPushed(InspectAdoptionItem::class, $delivery);
        $job = Queue::pushed(InspectAdoptionItem::class)->last();
        $job->handle(app(AdoptionInspector::class));
        $job->handle(app(AdoptionInspector::class));
        Queue::assertNotPushed(ReplicateStorageOperation::class);
    };
});

afterEach(function (): void {
    if (is_dir($this->directory)) {
        expect(glob($this->directory.'/*'))->toBe([]);
        rmdir($this->directory);
    }
});

it('hands one pinned intent through inspection, preparation and create-only replication', function (string $scenario): void {
    ($this->inspect)(1);
    $item = AdoptionItem::sole();
    expect($item->status)->toBe('inspected')->and($item->checksum)->toBe(hash('sha256', 'abc'))
        ->and($this->events->all())->toBe(['find replicas', 'read originals "src"'])
        ->and(ObjectState::count())->toBe(0)->and(ReplicationOperation::count())->toBe(0);
    $metadata = ['owner' => 'test'] + AdoptionIntent::fromItem($item)->identity();
    $this->events = collect();
    $this->client->expects('copyObject')->andReturnUsing(function (array $request) use ($scenario): void {
        $this->events->push('copy');
        $this->copyRequest = $request;
        $this->objects->put('originals', ['ETag' => '"prepared"', 'Metadata' => $request['Metadata']] + $this->objects['originals']);
        if ($scenario === 'expired lease') {
            $this->travel(400)->seconds();
        }
    });
    ($this->inspect)(2);
    expect($this->copyRequest)->toEqual($this->headers + [
        'Bucket' => 'originals', 'Key' => 'files/doc', 'CopySource' => 'originals/files/doc',
        'CopySourceIfMatch' => '"src"', 'MetadataDirective' => 'REPLACE', 'TaggingDirective' => 'COPY',
        'Metadata' => $metadata,
    ]);
    if ($scenario === 'expired lease') {
        expect(ObjectState::count())->toBe(0)->and(ReplicationOperation::count())->toBe(0)
            ->and(AdoptionItem::sole()->operation_uuid)->toBe($item->operation_uuid);
        ($this->inspect)(3);
    }
    expect($this->events->take(4)->all())->toBe(['find replicas', 'find originals', 'read originals "src"', 'copy'])
        ->and($this->events->last())->toBe('read originals "prepared"');
    $operation = ReplicationOperation::sole();
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->uuid)->toBe($item->operation_uuid)->and($operation->adoption_uuid)->toBe($this->runRecord->uuid)
        ->and($operation->generation)->toBe(1)->and($operation->checksum)->toBe($item->checksum)
        ->and(ObjectState::sole()->latest_operation_uuid)->toBe($operation->uuid)
        ->and(AdoptionItem::sole()->status)->toBe('replicating')->and($this->objects->has('replicas'))->toBeFalse();

    ($this->sweep)();
    $job = Queue::pushed(ReplicateStorageOperation::class)->sole();
    expect($job->operationUuid)->toBe($operation->uuid);
    if ($scenario === 'paused before replication') {
        $coordinator = app(AdoptionCoordinator::class);
        $coordinator->setPaused('documents', $this->runRecord->uuid, true);
        $later = now()->addMinutes(10)->toImmutable();
        expect(app(ReplicationOutbox::class)->dispatchableUuids($later, 1))->toBe([]);
        $job->handle(app(ReplicationOutbox::class), $this->executor);
        expect($operation->refresh()->status)->toBe(ReplicationStatus::Pending)
            ->and($operation->attempts)->toBe(0)->and($this->objects->has('replicas'))->toBeFalse();
        $coordinator->setPaused('documents', $this->runRecord->uuid, false);
        expect(app(ReplicationOutbox::class)->dispatchableUuids($later, 1))->toBe([$operation->uuid]);
    }
    if ($scenario === 'foreign destination') {
        // Identical bytes, but another writer owns this object.
        $foreign = ['ETag' => '"foreign"', 'Metadata' => ['owner' => 'other']] + $this->objects['originals'];
        $this->objects->put('replicas', $foreign);
        $this->client->shouldNotReceive('putObject');
    } else {
        $this->client->expects('putObject')->andReturnUsing(function (array $request) use ($scenario): void {
            $this->events->push('put');
            $request['Body'] = stream_get_contents($request['Body']);
            $this->putRequest = $request;
            $this->objects->put('replicas', ['ETag' => '"created"'] + collect($request)->except('Bucket', 'Key', 'IfNoneMatch')->all());
            if ($scenario === 'expired after creation') {
                $this->travel(400)->seconds();
            }
        });
    }
    $job->handle(app(ReplicationOutbox::class), $this->executor);
    if ($scenario === 'expired after creation') {
        expect($operation->refresh()->status)->toBe(ReplicationStatus::Processing)
            ->and($this->objects->has('replicas'))->toBeTrue();
        ($this->sweep)();
        Queue::assertPushed(ReplicateStorageOperation::class, 2);
        $job = Queue::pushed(ReplicateStorageOperation::class)->last();
    }
    $job->handle(app(ReplicationOutbox::class), $this->executor);
    expect($this->runRecord->refresh()->completed_count)->toBe(0);
    ($this->sweep)();
    expect($this->runRecord->refresh()->completed_count)->toBe($scenario === 'foreign destination' ? 0 : 1);
    ($this->sweep)();
    $run = $this->runRecord->refresh();
    expect($run->discovered_count)->toBe(1)->and($run->discovered_bytes)->toBe(3)
        ->and(FailoverState::sole()->fallback_ready)->toBeFalse();
    if ($scenario === 'foreign destination') {
        expect($this->objects['replicas'])->toBe($foreign)->and($this->events->last())->toBe('read replicas "foreign"')
            ->and(ReplicationOperation::sole()->status)->toBe(ReplicationStatus::Failed)
            ->and($run->status)->toBe('blocked')->and($run->blocked_reason)->toBe('replication_failed')
            ->and($run->completed_count)->toBe(0)->and($run->completed_bytes)->toBe(0);

        $coordinator = app(AdoptionCoordinator::class);
        $coordinator->retryFailed('documents', $run->uuid);
        expect($operation->refresh()->status)->toBe(ReplicationStatus::Pending)
            ->and($operation->execution_failures)->toBe(1)
            ->and(AdoptionItem::sole()->operation_uuid)->toBe($operation->uuid);
        ($this->sweep)();
        Queue::pushed(ReplicateStorageOperation::class)->last()->handle(app(ReplicationOutbox::class), $this->executor);
        ($this->sweep)();
        expect($run->refresh()->status)->toBe('blocked')
            ->and($operation->refresh()->execution_failures)->toBe(2)
            ->and($this->objects['replicas'])->toBe($foreign);
        ObjectState::sole()->update(['generation' => 2]);
        expect(fn () => $coordinator->retryFailed('documents', $run->uuid))->toThrow(RuntimeException::class, 'no longer current')
            ->and($run->refresh()->status)->toBe('blocked')
            ->and($operation->refresh()->status)->toBe(ReplicationStatus::Failed);

        return;
    }
    expect($this->putRequest)->toEqual($this->headers + [
        'Bucket' => 'replicas', 'Key' => 'doc', 'IfNoneMatch' => '*', 'ContentLength' => 3,
        'Body' => 'abc', 'Metadata' => $metadata,
    ])->and($this->events->last())->toBe('read replicas "created"')
        ->and(ReplicationOperation::sole()->status)->toBe(ReplicationStatus::Completed)
        ->and(AdoptionItem::count())->toBe(0)->and($run->completed_count)->toBe(1)->and($run->completed_bytes)->toBe(3);
    if (! in_array($scenario, ['normal delivery', 'changed headers'], true)) {
        return;
    }

    $outbox = app(ReplicationOutbox::class);
    FailoverState::sole()->forceFill([
        'preferred_stable_since' => now()->subMinutes(10), 'fallback_stable_since' => now()->subMinutes(10),
        'preferred_last_probe_at' => now(), 'fallback_last_probe_at' => now(),
        'preferred_probe_successes' => 10, 'fallback_probe_successes' => 10,
    ])->save();
    foreach (['originals' => 'files/', 'replicas' => ''] as $bucket => $prefix) {
        if ($scenario === 'changed headers') {
            $this->objects->put($bucket, ['CacheControl' => 'public'] + $this->objects[$bucket]);
        }
        $args = ['Bucket' => $bucket, 'Prefix' => $prefix, 'MaxKeys' => 500];
        $this->client->expects('listObjectsV2')->with($args)->andReturn(collect([
            'IsTruncated' => false, 'Contents' => [['Key' => $prefix.'doc', 'Size' => 3, 'ETag' => $this->objects[$bucket]['ETag']]],
        ]));
        if ($scenario === 'normal delivery') {
            $this->client->expects('listObjectsV2')->with($args + ['StartAfter' => $prefix.'doc'])->andReturn(collect(['IsTruncated' => false]));
        }
    }
    ($this->sweep)();
    expect($run->refresh()->status)->toBe('verifying')->and(FailoverState::sole()->fallback_ready)->toBeFalse();
    Queue::pushed(InspectAdoptionItem::class)->last()->handle(app(AdoptionInspector::class));
    ($this->sweep)();
    if ($scenario === 'changed headers') {
        expect($run->refresh()->status)->toBe('blocked')->and(FailoverState::sole()->fallback_ready)->toBeFalse();

        return;
    }
    expect($run->refresh()->status)->toBe('completed')->and(FailoverState::sole()->fallback_ready)->toBeTrue()
        ->and($outbox->isReadableFrom('documents', 'doc', 'second'))->toBeTrue();
    $outbox->withPreparedMutation(LogicalDiskMapping::fromConfig('documents'), 'doc', ReplicationOperationType::Delete,
        null, [], now()->toImmutable(), function ($mutation): void {
            expect($mutation->generation)->toBe(2);
        });
})->with(['normal delivery', 'expired lease', 'foreign destination', 'expired after creation', 'paused before replication', 'changed headers']);
