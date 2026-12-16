<?php

use Ephort\ResilientStorage\Adoption\AdoptionIntent;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\ObjectEvidence;
use Ephort\ResilientStorage\Adoption\SourcePreparation;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use GuzzleHttp\Psr7\Utils;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Str;

beforeEach(function (): void {
    config()->set([
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'my files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
    ]);
    $this->client = Mockery::mock();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($this->client);
    $manager = Mockery::mock(FilesystemManager::class);
    $manager->allows('build')->andReturn($adapter);
    $service = new SourcePreparation(new PhysicalDiskFactory($manager));
    $this->headers = [
        'ContentType' => 'text/plain', 'CacheControl' => 'private', 'ContentDisposition' => 'inline',
        'ContentLanguage' => 'en', 'ContentEncoding' => 'gzip',
    ];
    $this->metadata = ['owner' => 'example'];
    $this->item = (new AdoptionItem)->forceFill([
        'path' => 'dir/é +%2F?#', 'size' => 3, 'etag' => '"original"', 'operation_uuid' => (string) Str::uuid(),
        'checksum' => hash('sha256', 'abc'),
        'attributes_hash' => (new ObjectEvidence($this->headers, $this->metadata, null))->attributesHash(),
    ]);
    $this->key = 'my files/'.$this->item->path;
    $this->applied = $this->metadata + AdoptionIntent::fromItem($this->item)->identity();
    $this->prepare = fn () => $service->prepare(
        new AdoptionLayout('documents', new RcloneConfigurationFactory),
        $this->item,
        fn () => $this->client->guard(),
    );

    $this->client->allows('getBucketVersioning')->andReturn(collect(['@metadata' => ['statusCode' => 200]]))->byDefault();
    $this->fallback = ['Bucket' => 'replicas', 'Prefix' => $this->item->path, 'MaxKeys' => 1];
    $this->client->allows('listObjectsV2')->with($this->fallback)->andReturn(collect([
        'Prefix' => $this->item->path, 'KeyCount' => 0, 'IsTruncated' => false,
    ]))->byDefault();

    $this->observe = function (array $metadata, string $etag = '"original"', string $body = 'abc'): void {
        $object = ['Bucket' => 'originals', 'Key' => $this->key];
        $attributes = $this->headers + ['ContentLength' => 3, 'ETag' => $etag, 'Metadata' => $metadata];
        $this->client->expects('listObjectsV2')->with(['Bucket' => 'originals', 'Prefix' => $this->key, 'MaxKeys' => 1])
            ->ordered()->andReturn(collect([
                'Prefix' => $this->key, 'KeyCount' => 1, 'IsTruncated' => false,
                'Contents' => [['Key' => $this->key, 'Size' => 3, 'ETag' => $etag]],
            ]));
        $this->client->expects('headObject')->ordered()->andReturn(collect($attributes));
        $this->client->expects('getObjectTagging')->with($object)->ordered()->andReturn(collect(['TagSet' => []]));
        $this->client->expects('getObject')->with($object + [
            'IfMatch' => $etag, '@http' => ['stream' => true, 'decode_content' => false],
        ])->ordered()->andReturn(collect($attributes + ['Body' => Utils::streamFor($body)]));
    };
    $this->shape = function (bool $supported = true): void {
        $api = Mockery::mock();
        $api->expects('getOperation')->with('CopyObject')->andReturnSelf();
        $api->expects('getInput')->andReturnSelf();
        $api->expects('hasMember')->with('CopySourceIfMatch')->andReturn($supported);
        $this->client->expects('getApi')->ordered()->andReturn($api);
    };
});

it('guards a conditional same-key rewrite and returns freshly verified evidence', function (): void {
    ($this->observe)($this->metadata);
    ($this->shape)();
    $this->client->expects('guard')->ordered();
    $this->client->expects('copyObject')->with($this->headers + [
        'Bucket' => 'originals', 'Key' => $this->key,
        'CopySource' => 'originals/my%20files/dir/%C3%A9%20%2B%252F%3F%23',
        'CopySourceIfMatch' => '"original"', 'MetadataDirective' => 'REPLACE',
        'Metadata' => $this->applied, 'TaggingDirective' => 'COPY',
    ])->ordered();
    ($this->observe)($this->applied, '"new"');
    $this->client->expects('guard')->ordered();

    $verified = ($this->prepare)();
    expect($verified->headers)->toBe($this->headers)
        ->and($verified->metadata)->toEqual($this->applied)
        ->and($verified->checksum)->toBe($this->item->checksum);
});

it('recovers an applied intent without rewriting', function (): void {
    ($this->observe)($this->applied, '"new"');
    $this->client->expects('guard')->ordered();
    expect(($this->prepare)()->metadata)->toEqual($this->applied);
});

it('refuses writes without an explicit backend policy', function (): void {
    config()->set('resilient-storage.adoption.backends', []);
    expect($this->prepare)->toThrow(RuntimeException::class, 'Adoption writes are disabled.');
});

it('rejects versioning on either bucket', function (string $bucket): void {
    $this->client->expects('getBucketVersioning')->with(['Bucket' => $bucket])
        ->andReturn(collect(['@metadata' => ['statusCode' => 200], 'Status' => 'Suspended']));
    expect($this->prepare)->toThrow(RuntimeException::class, 'Adoption prerequisites no longer hold.');
})->with(['originals', 'replicas']);

it('rejects an occupied fallback key', function (): void {
    $this->client->expects('listObjectsV2')->with($this->fallback)->andReturn(collect([
        'Prefix' => $this->item->path, 'KeyCount' => 1, 'IsTruncated' => false,
        'Contents' => [['Key' => $this->item->path, 'Size' => 3, 'ETag' => '"other"']],
    ]));
    expect($this->prepare)->toThrow(RuntimeException::class, 'Adoption prerequisites no longer hold.');
});

it('rejects changed bytes even with the original etag', function (): void {
    ($this->observe)($this->metadata, '"original"', 'xyz');
    expect($this->prepare)->toThrow(RuntimeException::class, 'Adoption source changed.');
});

it('fails closed when the SDK lacks the condition', function (): void {
    ($this->observe)($this->metadata);
    ($this->shape)(false);
    expect($this->prepare)->toThrow(RuntimeException::class, 'Conditional S3 copy unavailable.');
});

it('stops on a failed guard and propagates provider errors unchanged', function (bool $guardFails): void {
    ($this->observe)($this->metadata);
    ($this->shape)();
    $failure = new RuntimeException('interrupted');
    $guard = $this->client->expects('guard')->ordered();
    ($guardFails ? $guard : $this->client->expects('copyObject')->ordered())->andThrow($failure);
    expect($this->prepare)->toThrow(fn (RuntimeException $error) => expect($error)->toBe($failure));
})->with([true, false]);

it('does not trust copy success without matching content and identity', function (bool $missingIdentity): void {
    ($this->observe)($this->metadata);
    ($this->shape)();
    $this->client->expects('guard')->ordered();
    $this->client->expects('copyObject')->ordered();
    ($this->observe)($missingIdentity ? $this->metadata : $this->applied, '"new"', $missingIdentity ? 'abc' : 'xyz');
    expect($this->prepare)->toThrow(RuntimeException::class, 'Adoption source verification failed.');
})->with([true, false]);
