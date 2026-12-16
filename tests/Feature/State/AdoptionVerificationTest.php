<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionInspector;
use Ephort\ResilientStorage\Adoption\AdoptionVerification;
use Ephort\ResilientStorage\Contracts\StorageHealthProbe;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Jobs\MonitorStorageHealth;
use Ephort\ResilientStorage\Jobs\VerifyAdoptionPage;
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
    $this->client->shouldNotReceive('copyObject', 'putObject', 'deleteObject');
    foreach (['originals', 'replicas'] as $bucket) {
        $this->client->shouldReceive('getBucketVersioning')->with(['Bucket' => $bucket])->atLeast()->once()
            ->andReturn(collect(['@metadata' => ['statusCode' => 200]]));
    }

    $this->coordinator = app(AdoptionCoordinator::class);
    $this->runRecord = $this->coordinator->start('documents', FailoverState::sole()->epoch);
    $this->runRecord->update([
        'discovery_complete' => true, 'discovered_count' => 1, 'completed_count' => 1,
        'discovered_bytes' => 3, 'completed_bytes' => 3,
    ]);
    FailoverState::sole()->forceFill([
        'preferred_stable_since' => now()->subMinutes(10), 'fallback_stable_since' => now()->subMinutes(10),
        'preferred_last_probe_at' => now(), 'fallback_last_probe_at' => now(),
        'preferred_probe_successes' => 10, 'fallback_probe_successes' => 10,
    ])->save();

    $uuid = Str::uuid()->toString();
    $checksum = hash('sha256', 'abc');
    $path = ['logical_disk' => 'documents', 'path' => 'doc', 'path_hash' => hash('sha256', 'doc'),
        'generation' => 2, 'checksum' => $checksum];
    $object = ObjectState::create($path + ['desired_state' => 'present', 'latest_operation_uuid' => $uuid]);
    ReplicationOperation::create($path + [
        'uuid' => $uuid, 'storage_object_state_id' => $object->id, 'state_epoch' => 1,
        'operation_type' => 'copy', 'target_backend' => 'second', 'status' => 'completed',
    ]);
    $this->identity = ['resilient-operation-uuid' => $uuid, 'resilient-generation' => '2', 'resilient-checksum' => $checksum];
    $this->source = ['Bucket' => 'originals', 'Prefix' => 'files/', 'MaxKeys' => 500];
    $this->target = ['Bucket' => 'replicas', 'Prefix' => '', 'MaxKeys' => 500];
    $this->page = function (array $args, array $keys, ?Closure $duringList = null): void {
        $this->client->expects('listObjectsV2')->with($args)->andReturnUsing(function () use ($keys, $duringList) {
            expect(DB::transactionLevel())->toBe(0);
            $duringList?->__invoke();

            return collect(['IsTruncated' => false, 'Contents' => array_map(
                fn (string $key) => ['Key' => $key, 'Size' => 3, 'ETag' => '"src"'], $keys,
            )]);
        });
    };
    $this->advance = fn () => app(AdoptionVerification::class)->advance('documents', $this->runRecord->uuid);
});

it('resumes verification after recurring probe overlap even if the first delivery is lost', function (): void {
    ReplicationOperation::query()->delete();
    ObjectState::query()->delete();
    $this->runRecord->update(['discovered_count' => 0, 'completed_count' => 0, 'discovered_bytes' => 0, 'completed_bytes' => 0]);
    $probe = $this->mock(StorageHealthProbe::class);
    $probe->expects('probe')->with('first')->twice()->andReturnUsing(function () {
        ($this->advance)();
        expect($this->runRecord->refresh()->waiting_for_probe)->toBeTrue()
            ->and(FailoverState::sole()->fallback_ready)->toBeFalse();

        return HealthProbeResult::healthy();
    });
    $probe->expects('probe')->with('second')->twice()->andReturn(HealthProbeResult::healthy());
    foreach ([1, 2] as $round) {
        $this->travel(60)->seconds();
        app()->call([new MonitorStorageHealth('documents'), 'handle']);
        Queue::assertPushed(VerifyAdoptionPage::class, $round);
    }
    ($this->page)($this->source, []);
    ($this->page)($this->target, []);
    $job = Queue::pushed(VerifyAdoptionPage::class)->last();
    app()->call([$job, 'handle']);
    expect(FailoverState::sole()->fallback_ready)->toBeTrue();
    app()->call([$job, 'handle']);
});

it('verifies a managed pair once and waits for empty pages before releasing the disk', function (): void {
    ($this->page)($this->source, ['files/doc']);
    ($this->page)($this->target, ['doc']);
    ($this->advance)();
    expect(AdoptionItem::sole()->path)->toBe('doc')->and(FailoverState::sole()->fallback_ready)->toBeFalse();

    $this->client->expects('listObjectsV2')->with(['Bucket' => 'replicas', 'Prefix' => 'doc', 'MaxKeys' => 1])
        ->andReturn(collect(['Prefix' => 'doc', 'KeyCount' => 1, 'IsTruncated' => false,
            'Contents' => [['Key' => 'doc', 'Size' => 3, 'ETag' => '"src"']]]));
    $headers = ['ContentType' => 'text/plain', 'ContentLength' => 3, 'ETag' => '"src"', 'Metadata' => $this->identity];
    $this->client->expects('headObject')->twice()->andReturn(collect($headers));
    $this->client->expects('getObjectTagging')->twice()->andReturn(collect(['TagSet' => []]));
    $this->client->expects('getObject')->twice()->andReturnUsing(fn () => collect($headers + ['Body' => Utils::streamFor('abc')]));
    $lease = $this->coordinator->claim('documents', $this->runRecord->uuid);
    $inspector = app(AdoptionInspector::class);
    $inspector->inspect($lease->id, $lease->lease_token);
    $inspector->inspect($lease->id, $lease->lease_token);
    expect(AdoptionItem::count())->toBe(0)->and(FailoverState::sole()->fallback_ready)->toBeFalse()
        ->and($this->runRecord->refresh()->completed_count)->toBe(1)->and($this->runRecord->completed_bytes)->toBe(3)
        ->and($this->runRecord->verified_count)->toBe(1)->and($this->runRecord->verified_bytes)->toBe(3);

    ($this->page)($this->source + ['StartAfter' => 'files/doc'], []);
    ($this->page)($this->target + ['StartAfter' => 'doc'], []);
    ($this->advance)();
    $state = FailoverState::sole();
    expect($this->runRecord->refresh()->status)->toBe('completed')
        ->and($state->adoption_uuid)->toBeNull()->and($state->fallback_ready)->toBeTrue()
        ->and($state->last_verified_at)->not->toBeNull()->and($state->last_verified_epoch)->toBe($state->epoch)
        ->and(ReplicationOperation::count())->toBe(1);
});

it('blocks when a present managed row was absent from both inventories even during discovery', function (): void {
    $this->runRecord->update(['discovered_count' => 0, 'completed_count' => 0, 'discovered_bytes' => 0, 'completed_bytes' => 0]);
    ($this->page)($this->source, []);
    ($this->page)($this->target, []);
    ($this->advance)();

    $state = FailoverState::sole();
    expect($this->runRecord->refresh()->status)->toBe('blocked')
        ->and($state->adoption_uuid)->toBe($this->runRecord->uuid)->and($state->fallback_ready)->toBeFalse();
});

it('resumes independent reserved-key cursors and blocks an extra target object', function (): void {
    ($this->page)($this->source, ['files/.resilient-storage/a']);
    ($this->page)($this->target, ['.resilient-storage/b']);
    ($this->advance)();
    expect(AdoptionItem::count())->toBe(0)->and(FailoverState::sole()->fallback_ready)->toBeFalse();

    ($this->page)($this->source + ['StartAfter' => 'files/.resilient-storage/a'], ['files/doc']);
    ($this->page)($this->target + ['StartAfter' => '.resilient-storage/b'], ['additional', 'doc']);
    ($this->advance)();
    expect($this->runRecord->refresh()->status)->toBe('blocked')->and(AdoptionItem::count())->toBe(0)
        ->and(FailoverState::sole()->fallback_ready)->toBeFalse();
});

it('discards a page read across pause and resume and retries from the original cursors', function (): void {
    ($this->page)($this->source, ['files/doc']);
    ($this->page)($this->target, ['doc'], function (): void {
        $this->coordinator->setPaused('documents', $this->runRecord->uuid, true);
        $this->coordinator->setPaused('documents', $this->runRecord->uuid, false);
    });
    ($this->advance)();
    expect(AdoptionItem::count())->toBe(0)->and(FailoverState::sole()->fallback_ready)->toBeFalse()
        ->and($this->runRecord->refresh()->source_cursor)->toBeNull()->and($this->runRecord->target_cursor)->toBeNull();

    ($this->page)($this->source, ['files/doc']);
    ($this->page)($this->target, ['doc']);
    ($this->advance)();
    expect(AdoptionItem::sole()->path)->toBe('doc');
});

it('cannot cut over when configuration changes while reading the final page', function (): void {
    ReplicationOperation::query()->delete();
    ObjectState::query()->delete();
    $this->runRecord->update(['discovered_count' => 0, 'completed_count' => 0, 'discovered_bytes' => 0, 'completed_bytes' => 0]);
    ($this->page)($this->source, []);
    ($this->page)($this->target, [], fn () => config()->set('filesystems.disks.second.root', 'changed'));
    expect($this->advance)->toThrow(RuntimeException::class, 'mapping changed')
        ->and(FailoverState::sole()->fallback_ready)->toBeFalse()
        ->and(FailoverState::sole()->adoption_uuid)->toBe($this->runRecord->uuid);
});

it('starts verification over after the uninterrupted health window changes', function (): void {
    ($this->page)($this->source, ['files/.resilient-storage/probe']);
    ($this->page)($this->target, ['.resilient-storage/probe']);
    ($this->advance)();
    $this->travel(700)->seconds();
    FailoverState::sole()->forceFill([
        'preferred_stable_since' => now()->subMinutes(6), 'fallback_stable_since' => now()->subMinutes(6),
        'preferred_last_probe_at' => now(), 'fallback_last_probe_at' => now(),
    ])->save();
    ($this->page)($this->source, ['files/doc']);
    ($this->page)($this->target, ['doc']);
    ($this->advance)();
    expect(AdoptionItem::sole()->path)->toBe('doc')->and(FailoverState::sole()->fallback_ready)->toBeFalse();
});
