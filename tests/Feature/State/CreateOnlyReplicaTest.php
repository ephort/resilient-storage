<?php

use Ephort\ResilientStorage\Adoption\AdoptionIntent;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\CreateOnlyReplica;
use Ephort\ResilientStorage\Adoption\ObjectEvidence;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->directory = sys_get_temp_dir().'/replica-'.Str::uuid();
    config()->set([
        'resilient-storage.spool.path' => $this->directory,
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas', 'root' => 'backup'],
        ],
    ]);
    $this->headers = ['ContentType' => 'text/plain', 'CacheControl' => 'private', 'ContentEncoding' => 'gzip'];
    $this->item = (new AdoptionItem)->forceFill([
        'path' => 'doc', 'size' => 3, 'etag' => '"original"', 'operation_uuid' => (string) Str::uuid(),
        'checksum' => hash('sha256', 'abc'),
        'attributes_hash' => (new ObjectEvidence($this->headers, ['owner' => 'test'], null))->attributesHash(),
    ]);
    $this->metadata = ['owner' => 'test'] + AdoptionIntent::fromItem($this->item)->identity();
    $manager = $this->mock(FilesystemManager::class);
    foreach (['originals' => 'files/doc', 'replicas' => 'backup/doc'] as $bucket => $key) {
        $client = $this->{$bucket} = Mockery::mock();
        $adapter = Mockery::mock(AwsS3V3Adapter::class);
        $adapter->allows('getClient')->andReturn($client);
        $manager->allows('build')->with(Mockery::subset(['bucket' => $bucket]))->andReturn($adapter);
        $client->allows('getBucketVersioning')->with(['Bucket' => $bucket])
            ->andReturn(collect(['@metadata' => ['statusCode' => 200]]))->byDefault();
        $client->allows('getObjectTagging')->andReturn(collect(['TagSet' => []]));
        $client->shouldNotReceive('copyObject', 'deleteObject');
        $client->allows('listObjectsV2')->with(['Bucket' => $bucket, 'Prefix' => $key, 'MaxKeys' => 1])
            ->andReturnUsing(function () use ($bucket, $key) {
                $present = $bucket === 'originals' || $this->present;

                return collect([
                    'Prefix' => $key, 'KeyCount' => (int) $present, 'IsTruncated' => false,
                    'Contents' => $present ? [['Key' => $key, 'Size' => 3, 'ETag' => '"'.$bucket.'"']] : [],
                ]);
            });
        $this->{"inspect_$bucket"} = function (string $bytes = 'abc', array $changes = []) use ($bucket, $key, $client): void {
            $attributes = $changes + $this->headers + [
                'ContentLength' => 3, 'ETag' => '"'.$bucket.'"', 'Metadata' => $this->metadata,
            ];
            $client->expects('headObject')->andReturn(collect($attributes));
            $client->expects('getObject')->with([
                'Bucket' => $bucket, 'Key' => $key, 'IfMatch' => '"'.$bucket.'"',
                '@http' => ['stream' => true, 'decode_content' => false],
            ])->andReturn(collect($attributes + ['Body' => Utils::streamFor($bytes)]));
        };
    }
    $this->present = false;
    $this->originals->shouldNotReceive('putObject');
    $this->replicas->allows('getApi')->andReturnSelf();
    $this->replicas->allows('getOperation')->with('PutObject')->andReturnSelf();
    $this->replicas->allows('getInput')->andReturnSelf();
    $this->replicas->allows('hasMember')->with('IfNoneMatch')->andReturn(true)->byDefault();
    $this->download = function (string $bytes = 'abc'): void {
        $this->originals->expects('getObject')->with([
            'Bucket' => 'originals', 'Key' => 'files/doc', 'IfMatch' => '"originals"',
            '@http' => ['stream' => true, 'decode_content' => false],
        ])->andReturn(collect(['Body' => Utils::streamFor($bytes), 'ContentLength' => 3, 'ETag' => '"originals"']));
    };
    $this->guarded = false;
    $this->copy = function (?Closure $guard = null): void {
        $layout = new AdoptionLayout('documents', app(RcloneConfigurationFactory::class));
        app(CreateOnlyReplica::class)->copy($layout, $this->item, $guard ?? fn () => $this->guarded = true);
    };
});

afterEach(function (): void {
    if (is_dir($this->directory)) {
        expect(glob($this->directory.'/*'))->toBe([]);
        rmdir($this->directory);
    }
});

it('guards a raw create-only upload and independently verifies the winning replica', function (int $status, string $bytes): void {
    ($this->inspect_originals)();
    ($this->download)();
    ($this->inspect_replicas)($bytes);
    $this->replicas->expects('putObject')->andReturnUsing(function (array $request) use ($status): void {
        expect($this->guarded)->toBeTrue()
            ->and(stream_get_contents($request['Body']))->toBe('abc')
            ->and($request)->toEqual($this->headers + [
                'Bucket' => 'replicas', 'Key' => 'backup/doc', 'IfNoneMatch' => '*',
                'ContentLength' => 3, 'Metadata' => $this->metadata, 'Body' => $request['Body'],
            ]);
        $this->present = true;
        if ($status !== 200) {
            throw new class('sensitive provider message', $status) extends RuntimeException
            {
                public function getStatusCode(): int
                {
                    return $this->getCode();
                }
            };
        }
    });
    if ($bytes === 'abc') {
        ($this->copy)();
    } else {
        expect($this->copy)->toThrow(RuntimeException::class, 'Object conflicts with adoption intent.');
    }
})->with([[200, 'abc'], [409, 'abc'], [412, 'abc'], [200, 'bad'], [412, 'bad']]);

it('accepts only exact pre-existing replicas without invoking the guard', function (bool $exact): void {
    $this->present = true;
    ($this->inspect_originals)();
    ($this->inspect_replicas)('abc', $exact ? [] : ['CacheControl' => 'public']);
    $this->replicas->shouldNotReceive('putObject');
    if ($exact) {
        ($this->copy)();
    } else {
        expect($this->copy)->toThrow(RuntimeException::class, 'Object conflicts with adoption intent.');
    }
    expect($this->guarded)->toBeFalse();
})->with([true, false]);

it('fails closed before writing', function (string $scenario): void {
    $this->replicas->shouldNotReceive('putObject');
    if ($scenario === 'policy') {
        config()->set('resilient-storage.adoption.backends.second', null);
    } elseif (in_array($scenario, ['originals', 'replicas'], true)) {
        $this->{$scenario}->expects('getBucketVersioning')->andReturn(collect(['Status' => 'Enabled', '@metadata' => ['statusCode' => 200]]));
    } else {
        ($this->inspect_originals)('abc', $scenario === 'identity' ? ['Metadata' => []] : []);
        if ($scenario === 'sdk') {
            $this->replicas->expects('hasMember')->with('IfNoneMatch')->andReturn(false);
        } elseif ($scenario !== 'identity') {
            ($this->download)($scenario);
        }
    }
    expect($this->copy)->toThrow(RuntimeException::class)
        ->and($this->guarded)->toBeFalse();
})->with(['policy', 'originals', 'replicas', 'identity', 'sdk', 'bad', 'ab']);

it('propagates guard and provider failures and releases the spool', function (bool $guardFails): void {
    ($this->inspect_originals)();
    ($this->download)();
    $failure = new class('interrupted') extends RuntimeException
    {
        public function getStatusCode(): int
        {
            return 409;
        }

        public function getAwsErrorCode(): string
        {
            return 'OperationAborted';
        }
    };
    if ($guardFails) {
        $this->replicas->shouldNotReceive('putObject');
    } else {
        $this->replicas->expects('putObject')->andThrow($failure);
    }
    expect(fn () => ($this->copy)($guardFails ? fn () => throw $failure : null))->toThrow($failure);
})->with([true, false]);
