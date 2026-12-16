<?php

use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\AdoptionPreflight;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
        'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
        'second' => ['driver' => 's3', 'bucket' => 'replicas'],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->client = Mockery::mock();
    $this->client->allows('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200]]))->byDefault();
    $this->client->allows('getObjectTagging')->andReturn(collect(['TagSet' => []]))->byDefault();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($this->client);
    $this->mock(FilesystemManager::class)->allows('build')->andReturn($adapter);
});

it('assesses both buckets without writing, probing, dispatching or changing readiness', function (): void {
    $this->client->expects('listObjectsV2')->with(['Bucket' => 'originals', 'Prefix' => 'files/', 'MaxKeys' => 500])
        ->andReturn(collect(['IsTruncated' => false, 'Contents' => [
            ['Key' => 'files/.resilient-storage/probes/temp', 'Size' => 1],
            ['Key' => 'files/secret.jpg', 'Size' => 321, 'ETag' => '"original"'],
        ]]));
    $this->client->expects('listObjectsV2')->with(['Bucket' => 'replicas', 'Prefix' => '', 'MaxKeys' => 500])
        ->andReturn(collect(['IsTruncated' => false]));
    $this->client->expects('headObject')->with(['Bucket' => 'originals', 'Key' => 'files/secret.jpg', 'IfMatch' => '"original"', '@http' => ['decode_content' => false]])
        ->andReturn(collect(['ContentLength' => 321, 'ContentType' => 'image/jpeg', 'ETag' => '"original"', 'CacheControl' => 'max-age=3600']));
    $this->client->shouldNotReceive('getObject');
    $before = FailoverState::firstOrFail()->getAttributes();
    DB::enableQueryLog();

    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('Pause external writers')
        ->expectsOutputToContain('Primary-only candidates')
        ->expectsOutputToContain('321')
        ->doesntExpectOutputToContain('secret.jpg')
        ->expectsOutputToContain('No changes made')
        ->assertSuccessful();

    foreach (DB::getQueryLog() as $query) {
        expect(strtolower($query['query']))->toStartWith('select ');
    }
    expect(FailoverState::firstOrFail()->getAttributes())->toBe($before);
    Queue::assertNothingPushed();
});

it('distinguishes existing managed paths, tombstones, collisions and extra fallback keys', function (): void {
    foreach (['b' => 'present', 'd' => 'deleted'] as $path => $state) {
        $object = ObjectState::create([
            'logical_disk' => 'documents', 'path' => $path, 'path_hash' => hash('sha256', $path),
            'generation' => 1, 'desired_state' => $state, 'latest_operation_uuid' => Str::uuid()->toString(),
            'checksum' => hash('sha256', ''),
        ]);
        if ($path === 'b') {
            ReplicationOperation::create([
                'uuid' => $object->latest_operation_uuid, 'storage_object_state_id' => $object->id,
                'logical_disk' => 'documents', 'path' => $path, 'path_hash' => $object->path_hash,
                'generation' => 1, 'state_epoch' => 1, 'operation_type' => 'copy', 'target_backend' => 'second',
                'status' => 'completed', 'checksum' => $object->checksum,
            ]);
            $identity = ['resilient-operation-uuid' => $object->latest_operation_uuid,
                'resilient-generation' => '1', 'resilient-checksum' => $object->checksum];
        }
    }
    $this->client->expects('headObject')->times(5)->andReturnUsing(fn ($args) => collect([
        'ContentType' => 'image/png', 'ContentLength' => 0, 'ETag' => '"x"',
        'Metadata' => basename($args['Key']) === 'b'
            ? $identity + ($args['Bucket'] === 'replicas' ? ['btime' => '2026-01-01T00:00:00Z', 'mtime' => '1767225600'] : [])
            : [],
    ]));
    $this->client->expects('listObjectsV2')->twice()->andReturnUsing(function (array $args) {
        $paths = $args['Bucket'] === 'originals' ? ['a', 'b', 'c', 'd', 'dir/'] : ['b', 'c', 'z'];

        return collect(['IsTruncated' => false, 'Contents' => array_map(
            fn ($key) => ['Key' => $args['Prefix'].$key, 'Size' => 0, 'ETag' => '"x"'], $paths
        )]);
    });

    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsTable(['Inventory (excluding reserved paths)', 'Observed'], [
            ['Primary objects', 5], ['Primary bytes', 0], ['Fallback objects', 3],
            ['Primary-only candidates', 1], ['Candidate bytes', 0], ['Tracked paths on both backends', 1],
            ['Tracked paths missing on primary', 0], ['Untracked pairs requiring review', 1],
            ['Potential conflicts', 1], ['Fallback-only objects', 1], ['Unsupported paths or sizes', 1],
            ['Unsupported metadata or tags', 0],
            ['Reserved paths excluded', 0],
        ])->assertFailed();
});

it('never reports a partial scan as complete or exposes provider errors', function (): void {
    $this->client->expects('listObjectsV2')->times(3)->andReturnUsing(function (array $args) {
        if (isset($args['ContinuationToken'])) {
            throw new RuntimeException('secret token');
        }

        return collect($args['Bucket'] === 'originals'
            ? ['IsTruncated' => true, 'NextContinuationToken' => 'secret token', 'Contents' => [['Key' => 'files/a', 'Size' => 1]]]
            : ['IsTruncated' => false]);
    });
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('Assessment incomplete')
        ->doesntExpectOutputToContain('secret token')
        ->doesntExpectOutputToContain('Primary-only candidates')
        ->assertFailed();
});

it('keeps state lookups bounded when the two inventories have different page boundaries', function (): void {
    $this->client->allows('headObject')->andReturn(collect(['ContentType' => 'image/png', 'ContentLength' => 2, 'ETag' => '"x"']));
    $this->client->expects('listObjectsV2')->times(5)->andReturnUsing(function (array $args) {
        $primary = $args['Bucket'] === 'originals';
        $offset = (int) ($args['ContinuationToken'] ?? 0);
        $end = min($offset + ($primary ? 400 : 500), $primary ? 1001 : 501);
        $more = $end < ($primary ? 1001 : 501);
        $contents = [];
        for ($i = $offset; $i < $end; $i++) {
            $contents[] = ['Key' => $args['Prefix'].sprintf('%04d', $primary ? $i : 2 * $i), 'Size' => 2, 'ETag' => '"x"'];
        }

        return collect(['Contents' => $contents, 'IsTruncated' => $more]
            + ($more ? ['NextContinuationToken' => (string) $end] : []));
    });
    DB::enableQueryLog();
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsTable(['Inventory (excluding reserved paths)', 'Observed'], [
            ['Primary objects', 1001], ['Primary bytes', 2002], ['Fallback objects', 501],
            ['Primary-only candidates', 500], ['Candidate bytes', 1000], ['Tracked paths on both backends', 0],
            ['Tracked paths missing on primary', 0], ['Untracked pairs requiring review', 501],
            ['Potential conflicts', 0], ['Fallback-only objects', 0], ['Unsupported paths or sizes', 0],
            ['Unsupported metadata or tags', 0],
            ['Reserved paths excluded', 0],
        ])->assertFailed();
    $lookups = collect(DB::getQueryLog())->filter(fn ($query) => str_contains($query['query'], 'object_states'));
    expect($lookups)->toHaveCount(4); // Three batches and the final count of expected objects.
});

it('distinguishes divergent content from matching unowned pairs without granting readiness', function (): void {
    $this->client->expects('listObjectsV2')->twice()->andReturnUsing(fn ($args) => collect([
        'IsTruncated' => false,
        'Contents' => [
            ['Key' => $args['Prefix'].'a', 'Size' => 3, 'ETag' => '"one"'],
            ['Key' => $args['Prefix'].'b', 'Size' => 3, 'ETag' => '"two"'],
        ],
    ]));
    $headers = fn ($args) => ['ContentType' => 'text/plain', 'ContentLength' => 3, 'ETag' => $args['IfMatch']];
    $this->client->expects('headObject')->times(4)->andReturnUsing(fn ($args) => collect($headers($args)));
    $this->client->expects('getObject')->times(4)->andReturnUsing(fn ($args) => collect($headers($args) + [
        'Body' => Utils::streamFor($args['Key'] === 'b' ? 'new' : 'old'),
    ]));
    $this->artisan('resilient-storage:adopt documents --dry-run --verify-content')
        ->expectsTable(['Inventory (excluding reserved paths)', 'Observed'], [
            ['Primary objects', 2], ['Primary bytes', 6], ['Fallback objects', 2],
            ['Primary-only candidates', 0], ['Candidate bytes', 0], ['Tracked paths on both backends', 0],
            ['Tracked paths missing on primary', 0], ['Untracked pairs requiring review', 1],
            ['Potential conflicts', 1], ['Fallback-only objects', 0], ['Unsupported paths or sizes', 0],
            ['Unsupported metadata or tags', 0], ['Reserved paths excluded', 0],
        ])->assertFailed();
    expect(FailoverState::firstOrFail()->fallback_ready)->toBeFalse();
    Queue::assertNothingPushed();
});

it('blocks versioned buckets before scanning', function (string $status): void {
    $this->client->expects('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200], 'Status' => $status]));
    $this->client->shouldNotReceive('listObjectsV2');
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('unversioned buckets')->assertFailed();
})->with(['Enabled', 'Suspended']);

it('does not discard timestamp metadata from untracked primary objects', function (): void {
    $this->client->expects('listObjectsV2')->twice()->andReturnUsing(fn ($args) => collect([
        'IsTruncated' => false, 'Contents' => $args['Bucket'] === 'originals'
            ? [['Key' => 'files/a', 'Size' => 3, 'ETag' => '"opaque"']] : [],
    ]));
    $this->client->expects('headObject')->andReturn(collect([
        'ContentType' => 'text/plain', 'ContentLength' => 3, 'ETag' => '"opaque"', 'Metadata' => ['mtime' => 'user-data'],
    ]));
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('Unsupported metadata or tags')->assertFailed();
});

it('rejects equal replicas whose bytes disagree with the durable generation', function (): void {
    $uuid = Str::uuid()->toString();
    $checksum = hash('sha256', 'old');
    $path = ['logical_disk' => 'documents', 'path' => 'a', 'path_hash' => hash('sha256', 'a'),
        'generation' => 1, 'checksum' => $checksum];
    $object = ObjectState::create($path + ['desired_state' => 'present', 'latest_operation_uuid' => $uuid]);
    ReplicationOperation::create($path + [
        'uuid' => $uuid, 'storage_object_state_id' => $object->id, 'state_epoch' => 1,
        'operation_type' => 'copy', 'target_backend' => 'second', 'status' => 'completed',
    ]);
    $this->client->expects('listObjectsV2')->twice()->andReturnUsing(fn ($args) => collect([
        'IsTruncated' => false, 'Contents' => [['Key' => $args['Prefix'].'a', 'Size' => 3, 'ETag' => '"opaque"']],
    ]));
    $headers = ['ContentType' => 'text/plain', 'ContentLength' => 3, 'ETag' => '"opaque"', 'Metadata' => [
        'resilient-operation-uuid' => $uuid, 'resilient-generation' => '1', 'resilient-checksum' => $checksum,
    ]];
    $this->client->expects('headObject')->twice()->andReturn(collect($headers));
    $this->client->expects('getObject')->twice()->andReturnUsing(fn () => collect($headers + ['Body' => Utils::streamFor('new')]));

    $this->artisan('resilient-storage:adopt documents --dry-run --verify-content')
        ->expectsOutputToContain('SHA-256 computed')->assertFailed();
    expect(FailoverState::firstOrFail()->fallback_ready)->toBeFalse();
});

it('detects tracked objects missing from both inventories', function (): void {
    ObjectState::create([
        'logical_disk' => 'documents', 'path' => 'missing', 'path_hash' => hash('sha256', 'missing'),
        'generation' => 1, 'desired_state' => 'present',
    ]);
    $this->client->expects('listObjectsV2')->twice()->andReturn(collect(['IsTruncated' => false]));
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('Tracked paths missing on primary')->assertFailed();
});

it('rejects roots that can address different keys through Flysystem and rclone', function (string $root): void {
    config()->set('filesystems.disks.first.root', $root);
    $this->client->shouldNotReceive('listObjectsV2');
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('normalized relative roots')->assertFailed();
})->with(['/', '/files', 'files/../archive', 'files//archive', 'files\\archive']);

it('rejects overlapping buckets before listing', function (): void {
    config()->set('filesystems.disks.second.bucket', 'originals');
    $this->client->shouldNotReceive('listObjectsV2');
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('distinct bucket names')->assertFailed();
});

it('rejects shared logical namespaces even when another disk aliases the bucket', function (string $root, string $source = 'files'): void {
    config()->set([
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks.first.root' => $source,
        'filesystems.disks.alias' => ['driver' => 's3', 'bucket' => 'originals', 'root' => $root],
        'filesystems.disks.other' => ['driver' => 'resilient', 'preferred' => 'alias', 'fallback' => 'third'],
        'filesystems.disks.third' => ['driver' => 's3', 'bucket' => 'other'],
    ]);
    $this->client->shouldNotReceive('listObjectsV2');
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('Another logical disk')->assertFailed();
    $layout = new AdoptionLayout('documents', app(RcloneConfigurationFactory::class));
    expect(fn () => app(AdoptionPreflight::class)->check($layout))
        ->toThrow(RuntimeException::class, 'Another logical disk');
})->with(['', 'files', 'files/overlap', 'files\\', [' files ', ' files ']]);

it('allows distinct sibling roots and reports the intended metadata change', function (): void {
    config()->set([
        'filesystems.disks.alias' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files-other'],
        'filesystems.disks.other' => ['driver' => 'resilient', 'preferred' => 'alias', 'fallback' => 'third'],
        'filesystems.disks.third' => ['driver' => 's3', 'bucket' => 'other'],
    ]);
    $this->client->expects('listObjectsV2')->twice()->andReturn(collect(['IsTruncated' => false]));
    $this->artisan('resilient-storage:adopt documents --dry-run')
        ->expectsOutputToContain('disabled or incomplete')
        ->expectsOutputToContain('replace primary metadata')->assertSuccessful();
});

it('does not start an adoption without dry-run', function (): void {
    $this->client->shouldNotReceive('listObjectsV2');
    $this->artisan('resilient-storage:adopt documents')->assertExitCode(2);
    Queue::assertNothingPushed();
});
