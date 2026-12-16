<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionInspector;
use Ephort\ResilientStorage\Adoption\AdoptionIntent;
use Ephort\ResilientStorage\Adoption\ListedObject;
use Ephort\ResilientStorage\Adoption\ObjectEvidence;
use Ephort\ResilientStorage\Jobs\InspectAdoptionItem;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set([
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->client = Mockery::mock();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($this->client);
    $this->mock(FilesystemManager::class)->allows('build')->andReturn($adapter);
    $this->coordinator = app(AdoptionCoordinator::class);
    $this->runRecord = $this->coordinator->start('documents', FailoverState::sole()->epoch);
    $this->client->expects('listObjectsV2')->with(['Bucket' => 'originals', 'Prefix' => 'files/', 'MaxKeys' => 500])
        ->andReturn(collect(['IsTruncated' => false, 'Contents' => [['Key' => 'files/doc', 'Size' => 3, 'ETag' => '"src"']]]));
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    Queue::assertPushed(InspectAdoptionItem::class, 1);
    $this->job = Queue::pushed(InspectAdoptionItem::class)->sole();
    $this->deliver = fn () => $this->job->handle(app(AdoptionInspector::class));
    $this->client->shouldNotReceive('copyObject', 'putObject', 'deleteObject');
    $this->client->allows('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200]]))->byDefault();
    $this->client->allows('getObjectTagging')->andReturn(collect(['TagSet' => []]))->byDefault();
    $this->lookup = ['Bucket' => 'replicas', 'Prefix' => 'doc', 'MaxKeys' => 1];
    $this->client->allows('listObjectsV2')->with($this->lookup)
        ->andReturn(collect(['Prefix' => 'doc', 'KeyCount' => 0, 'IsTruncated' => false]))->byDefault();
    $this->headers = ['ContentType' => 'text/plain', 'ContentLength' => 3, 'CacheControl' => 'private', 'ETag' => '"src"'];
});

it('consumes one delivery token and pins verified evidence without manufacturing a generation', function (): void {
    $this->client->expects('headObject')->andReturn(collect($this->headers));
    $this->client->expects('getObject')->andReturnUsing(function () {
        expect(DB::transactionLevel())->toBe(0);
        ($this->deliver)(); // Concurrent duplicate while the first worker holds its replacement token.

        return collect($this->headers + ['Body' => Utils::streamFor('abc')]);
    });
    ($this->deliver)();
    ($this->deliver)();
    $item = AdoptionItem::sole();
    expect($item->status)->toBe('inspected')->and($item->lease_token)->toBeNull()
        ->and($item->checksum)->toBe(hash('sha256', 'abc'))->and($item->attributes_hash)->toHaveLength(64)
        ->and(ObjectState::count())->toBe(0)->and(ReplicationOperation::count())->toBe(0)
        ->and($this->runRecord->refresh()->completed_count)->toBe(0)->and(FailoverState::sole()->fallback_ready)->toBeFalse();
});

it('retains the same intent across interrupted source and destination writes', function (): void {
    $headers = ['ContentType' => 'text/plain', 'CacheControl' => 'private'];
    $metadata = ['owner' => 'test'];
    $this->client->expects('headObject')->andReturn(collect($this->headers + ['Metadata' => $metadata]));
    $this->client->expects('getObject')->andReturn(collect($this->headers + ['Metadata' => $metadata, 'Body' => Utils::streamFor('abc')]));
    ($this->deliver)();
    $intent = AdoptionIntent::fromItem(AdoptionItem::sole());
    $checksum = hash('sha256', 'abc');
    $legacy = new ObjectEvidence($headers, $metadata, $checksum);
    $applied = new ObjectEvidence($headers, $metadata + $intent->identity(), $checksum);
    $initial = new ListedObject(3, '"src"');
    $rewritten = new ListedObject(3, '"new"');
    $retry = AdoptionIntent::fromItem(AdoptionItem::sole());
    expect($retry->identity())->toBe($intent->identity())
        ->and($retry->matchesOriginal($initial, $legacy))->toBeTrue()
        ->and($retry->matchesOriginal($rewritten, $legacy))->toBeFalse()
        ->and($retry->matchesOriginal($initial, $applied))->toBeFalse()
        ->and($retry->matchesApplied($rewritten, $applied))->toBeTrue()
        ->and($retry->matchesApplied($initial, $applied))->toBeTrue()
        ->and($retry->matchesApplied($initial, $legacy))->toBeFalse()
        ->and($retry->matchesApplied($initial, new ObjectEvidence($headers, $applied->metadata, hash('sha256', 'def'))))->toBeFalse()
        ->and($retry->matchesApplied($initial, new ObjectEvidence(['CacheControl' => 'public'] + $headers, $applied->metadata, $checksum)))->toBeFalse();
    foreach (['owner', ...array_keys($intent->identity())] as $key) {
        $foreign = new ObjectEvidence($headers, [$key => 'other'] + $applied->metadata, $checksum);
        expect($retry->matchesApplied($initial, $foreign))->toBeFalse();
    }
    expect(ReplicationOperation::count())->toBe(0);
});

it('discards late evidence after pause and resume or a replaced lease', function (bool $pause): void {
    $this->client->expects('headObject')->andReturn(collect($this->headers));
    $this->client->expects('getObject')->andReturnUsing(function () use ($pause) {
        $uuid = $this->runRecord->uuid;
        if ($pause) {
            $this->coordinator->setPaused('documents', $uuid, true);
            $this->coordinator->setPaused('documents', $uuid, false);
        } else {
            $this->travel(400)->seconds();
        }
        $this->newLease = $this->coordinator->claim('documents', $uuid);

        return collect($this->headers + ['Body' => Utils::streamFor('abc')]);
    });
    ($this->deliver)();
    $item = AdoptionItem::sole();
    expect($item->status)->toBe('processing')->and($item->checksum)->toBeNull()
        ->and($item->lease_token)->toBe($this->newLease->lease_token);
})->with([true, false]);

it('only accounts for an existing pair once and only with matching durable identity', function (string $scenario): void {
    $uuid = Str::uuid()->toString();
    $checksum = hash('sha256', 'abc');
    $identity = ['resilient-operation-uuid' => $uuid, 'resilient-generation' => '2', 'resilient-checksum' => $checksum];
    if ($scenario !== 'unowned') {
        $path = ['logical_disk' => 'documents', 'path' => 'doc', 'path_hash' => hash('sha256', 'doc'),
            'generation' => 2, 'checksum' => $checksum];
        $object = ObjectState::create($path + ['desired_state' => $scenario === 'deleted' ? 'deleted' : 'present', 'latest_operation_uuid' => $uuid]);
        ReplicationOperation::create($path + [
            'uuid' => $uuid, 'storage_object_state_id' => $object->id, 'state_epoch' => 1,
            'operation_type' => 'copy', 'target_backend' => 'second', 'status' => 'completed',
        ]);
    }
    $this->client->expects('listObjectsV2')->with($this->lookup)->andReturn(collect([
        'Prefix' => 'doc', 'KeyCount' => 1, 'IsTruncated' => false, 'Contents' => [['Key' => 'doc', 'Size' => 3, 'ETag' => '"src"']],
    ]));
    $headers = $this->headers + ['Metadata' => $scenario === 'unowned' ? [] : $identity];
    $this->client->expects('headObject')->twice()->andReturn(collect($headers));
    $this->client->expects('getObject')->twice()->andReturnUsing(fn () => collect($headers + [
        'Body' => Utils::streamFor($scenario === 'corrupt' ? 'xyz' : 'abc'),
    ]));
    ($this->deliver)();
    ($this->deliver)();
    $run = $this->runRecord->refresh();
    if ($scenario === 'managed') {
        expect($run->completed_count)->toBe(1)->and($run->completed_bytes)->toBe(3)->and(AdoptionItem::count())->toBe(0);
    } else {
        expect($run->status)->toBe('blocked')->and($run->completed_count)->toBe(0)->and(AdoptionItem::sole()->status)->toBe('failed');
    }
    expect(FailoverState::sole()->fallback_ready)->toBeFalse();
})->with(['managed', 'deleted', 'unowned', 'corrupt']);

it('suspends only the unavailable backend without losing the item or charging a retry', function (): void {
    $this->client->expects('listObjectsV2')->with($this->lookup)->andThrow(new class extends RuntimeException
    {
        public function getStatusCode(): int
        {
            return 503;
        }
    });
    ($this->deliver)();
    $state = FailoverState::sole();
    expect($state->fallback_suspended)->toBeTrue()->and($state->preferred_suspended)->toBeFalse()
        ->and(AdoptionItem::sole()->status)->toBe('pending')->and($this->runRecord->refresh()->status)->toBe('running')
        ->and($this->coordinator->claim('documents', $this->runRecord->uuid))->toBeNull();
});

it('blocks ambiguous source failures without storing provider messages', function (): void {
    $this->client->expects('headObject')->andThrow(new RuntimeException('provider-secret'));
    ($this->deliver)();
    expect($this->runRecord->refresh()->blocked_reason)->toBe('inspection_failed')
        ->and(AdoptionItem::sole()->status)->toBe('failed')->and(FailoverState::sole()->fallback_ready)->toBeFalse();
});

it('blocks metadata that would overflow after adding the managed identity', function (): void {
    $headers = $this->headers + ['Metadata' => ['custom' => str_repeat('a', 1900)]];
    $this->client->expects('headObject')->andReturn(collect($headers));
    $this->client->expects('getObject')->andReturn(collect($headers + ['Body' => Utils::streamFor('abc')]));
    ($this->deliver)();
    expect($this->runRecord->refresh()->blocked_reason)->toBe('unsupported_metadata')
        ->and(AdoptionItem::sole()->operation_uuid)->toBeNull();
});
