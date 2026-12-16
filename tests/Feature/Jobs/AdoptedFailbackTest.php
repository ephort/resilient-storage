<?php

use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Jobs\FinalizeStorageRecovery;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => [],
        'filesystems.disks' => [
            'documents' => [
                'driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second',
                'automatic_failback' => true,
            ],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    Queue::fake();
    $this->executor = $this->mock(ReplicationExecutor::class);
    $this->executor->shouldNotReceive('verifyOneWay', 'inspectObjectIdentity', 'copyObject', 'deleteObject');
    $this->client = Mockery::mock();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($this->client);
    $this->mock(FilesystemManager::class)->allows('build')->andReturn($adapter);
    $this->client->shouldNotReceive('copyObject', 'putObject', 'deleteObject');
    $this->client->allows('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200]]));

    $layout = new AdoptionLayout('documents', app(RcloneConfigurationFactory::class));
    $now = now()->toImmutable();
    (new FailoverState)->forceFill([
        'logical_disk' => 'documents', 'preferred_backend' => 'first', 'fallback_backend' => 'second',
        'active_backend' => 'second', 'fallback_ready' => true, 'epoch' => 7,
        'adopted_namespace' => $layout->namespaceFingerprint,
        'recovery_phase' => RecoveryPhase::Recovering, 'recovery_started_at' => $now->subMinutes(20),
        'preferred_stable_since' => $now->subMinutes(20), 'fallback_stable_since' => $now->subMinutes(20),
        'preferred_last_probe_at' => $now, 'fallback_last_probe_at' => $now,
        'preferred_probe_successes' => 20, 'fallback_probe_successes' => 20,
        'preferred_consecutive_successes' => 20, 'fallback_consecutive_successes' => 20,
    ])->save();

    $uuid = Str::uuid()->toString();
    $checksum = hash('sha256', 'abc');
    $path = [
        'logical_disk' => 'documents', 'path' => 'doc', 'path_hash' => hash('sha256', 'doc'),
        'generation' => 2, 'checksum' => $checksum,
    ];
    $object = ObjectState::create($path + ['desired_state' => 'present', 'latest_operation_uuid' => $uuid]);
    ReplicationOperation::create($path + [
        'uuid' => $uuid, 'storage_object_state_id' => $object->id, 'state_epoch' => 1,
        'operation_type' => 'copy', 'target_backend' => 'second', 'status' => 'completed',
    ]);

    $this->page = function (array $primary, array $fallback, ?string $after = null): void {
        foreach (['originals' => $primary, 'replicas' => $fallback] as $bucket => $paths) {
            $prefix = $bucket === 'originals' ? 'files/' : '';
            $args = ['Bucket' => $bucket, 'Prefix' => $prefix, 'MaxKeys' => 32];
            if ($after !== null) {
                $args['StartAfter'] = $prefix.$after;
            }
            $this->client->expects('listObjectsV2')->with($args)->andReturn(collect([
                'IsTruncated' => false,
                'Contents' => array_map(fn (string $path) => [
                    'Key' => $prefix.$path, 'Size' => 3, 'ETag' => '"src"',
                ], $paths),
            ]));
        }
    };
    $this->pair = function (string $fallbackBody = 'abc', ?Closure $afterReads = null) use ($uuid, $checksum): void {
        ($this->page)(['doc'], ['doc']);
        $headers = [
            'ContentType' => 'text/plain', 'ContentLength' => 3, 'ETag' => '"src"',
            'Metadata' => [
                'resilient-operation-uuid' => $uuid, 'resilient-generation' => '2', 'resilient-checksum' => $checksum,
            ],
        ];
        $reads = 0;
        foreach (['originals' => 'files/doc', 'replicas' => 'doc'] as $bucket => $key) {
            $matches = Mockery::subset(['Bucket' => $bucket, 'Key' => $key]);
            $this->client->expects('headObject')->with($matches)->andReturn(collect($headers));
            $this->client->expects('getObjectTagging')->with($matches)->andReturn(collect(['TagSet' => []]));
            $body = $bucket === 'replicas' ? $fallbackBody : 'abc';
            $this->client->expects('getObject')->with($matches)->andReturnUsing(
                function () use (&$reads, $afterReads, $headers, $body) {
                    expect(DB::transactionLevel())->toBe(0);
                    if (++$reads === 2) {
                        $afterReads?->__invoke();
                    }

                    return collect($headers + ['Body' => Utils::streamFor($body)]);
                },
            );
        }
    };
    $this->advance = function (): FailoverState {
        (new FinalizeStorageRecovery('documents', 7))->handle(
            app(StorageStateManager::class), app(ReplicationOutbox::class), $this->executor,
        );

        return FailoverState::sole();
    };
    $this->assertBlocked = function (): void {
        $state = ($this->advance)();
        expect($state->active_backend)->toBe('second')
            ->and($state->recovery_phase)->toBe(RecoveryPhase::Blocked)
            ->and($state->last_verified_epoch)->toBeNull();
    };
});

it('resumes adopted SDK verification without rclone and fails back only after paired empty pages', function (): void {
    ($this->pair)();
    $state = ($this->advance)();
    expect($state->active_backend)->toBe('second')
        ->and($state->recovery_phase)->toBe(RecoveryPhase::Verifying)
        ->and($state->recovery_checkpoint)->toBeArray()->not->toBeEmpty()
        ->and($state->last_verified_epoch)->toBeNull();

    ($this->page)([], [], 'doc');
    $state = ($this->advance)();
    expect($state->active_backend)->toBe('first')
        ->and($state->recovery_phase)->toBe(RecoveryPhase::Idle)
        ->and($state->recovery_checkpoint)->toBeNull()
        ->and($state->last_verified_epoch)->toBe(7)
        ->and($state->epoch)->toBe(8);
});

it('blocks failback when matching metadata hides corrupt bytes', function (): void {
    ($this->pair)('abd');
    ($this->assertBlocked)();
});

it('retries an incomplete stream without accepting it as verified', function (): void {
    ($this->pair)('ab');
    $state = ($this->advance)();
    expect($state->recovery_phase)->toBe(RecoveryPhase::Recovering)
        ->and($state->active_backend)->toBe('second')->and($state->last_verified_epoch)->toBeNull();
    ($this->pair)();
    ($this->advance)();
    ($this->page)([], [], 'doc');
    expect(($this->advance)()->active_backend)->toBe('first');
});

it('blocks identical loss of declared object headers', function (array $metadata): void {
    ReplicationOperation::sole()->update(['object_metadata' => $metadata]);
    ($this->pair)();
    ($this->assertBlocked)();
})->with([
    [['content_type' => 'image/png']],
    [['mime_type' => 'application/pdf']],
    [['headers' => ['ContentDisposition' => 'attachment']]],
]);

it('blocks identical loss of declared user metadata on both providers', function (): void {
    ReplicationOperation::sole()->update(['object_metadata' => ['metadata' => ['Owner' => 'example']]]);
    ($this->pair)();
    ($this->assertBlocked)();
});

it('cannot promote a partial checkpoint or bypass verification through the switching phase', function (): void {
    ($this->pair)();
    ($this->advance)();
    $states = app(StorageStateManager::class);
    $states->recordVerificationSucceeded('documents', 7, now()->toImmutable());
    expect(FailoverState::sole()->recovery_phase)->toBe(RecoveryPhase::Verifying);
    FailoverState::sole()->update(['recovery_phase' => RecoveryPhase::Switching, 'last_verified_epoch' => 7]);
    expect(($this->advance)()->active_backend)->toBe('second');
});

it('does not publish a page while a probe is outstanding', function (): void {
    ($this->pair)(afterReads: fn () => FailoverState::sole()->update(['preferred_probing' => true]));
    $state = ($this->advance)();
    expect($state->active_backend)->toBe('second')->and($state->recovery_checkpoint)->toBeNull();
});

it('blocks failback when both inventories omit a managed present object', function (): void {
    ($this->page)([], []);
    ($this->assertBlocked)();
});

it('blocks failback on an extra object after the managed pair', function (array $primary, array $fallback): void {
    ($this->pair)();
    expect(($this->advance)()->recovery_checkpoint)->toBeArray();

    ($this->page)($primary, $fallback, 'doc');
    ($this->assertBlocked)();
})->with([
    'preferred only' => [['extra'], []],
    'fallback only' => [[], ['extra']],
]);

it('discards verification progress when the epoch changes during SDK reads', function (): void {
    ($this->pair)(afterReads: fn () => FailoverState::sole()->increment('epoch'));
    $state = ($this->advance)();
    expect($state->epoch)->toBe(8)
        ->and($state->active_backend)->toBe('second')
        ->and($state->last_verified_epoch)->toBeNull()
        ->and($state->recovery_checkpoint)->toBeNull();
});

it('blocks failback when the physical mapping drifts between pages', function (): void {
    ($this->pair)();
    expect(($this->advance)()->recovery_checkpoint)->toBeArray();

    config()->set('filesystems.disks.second.root', 'changed');
    $this->client->shouldNotReceive('listObjectsV2')->with(Mockery::subset(['Prefix' => 'changed/']));
    ($this->assertBlocked)();
});
