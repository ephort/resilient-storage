<?php

use Ephort\ResilientStorage\Adoption\ListedObject;
use Ephort\ResilientStorage\Adoption\S3BucketReader;
use Psr\Http\Message\StreamInterface;

beforeEach(function (): void {
    $this->client = Mockery::mock();
    $this->reader = new S3BucketReader($this->client, 'bucket', 'archive');
    $this->listed = new ListedObject(4, '"opaque-2"');
    $this->object = ['Bucket' => 'bucket', 'Key' => 'archive/file'];
    $this->conditional = $this->object + ['IfMatch' => $this->listed->etag, '@http' => ['decode_content' => false]];
    $this->head = [
        'ETag' => $this->listed->etag,
        'ContentLength' => '4',
        'ContentType' => 'application/octet-stream',
        'Metadata' => ['Source' => 'import', 'Batch' => '7'],
    ];
});

it('looks up the raw physical key in one sorted listing', function (string $root, string $key, string $suffix): void {
    $reader = new S3BucketReader($this->client, 'bucket', $root);
    $this->client->expects('listObjectsV2')->with(['Bucket' => 'bucket', 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturn(collect([
            'Prefix' => $key, 'KeyCount' => 1, 'IsTruncated' => true, 'NextContinuationToken' => 'more',
            'Contents' => [['Key' => $key.$suffix, 'ETag' => '"opaque-2"', 'Size' => '4']],
        ]));

    expect($reader->find('dir/file%20+'))->toEqual($suffix === '' ? $this->listed : null);
})->with([
    'no root' => ['', 'dir/file%20+', ''],
    'raw root' => ['a//b', 'a//b/dir/file%20+', ''],
    'longer sibling' => ['archive', 'archive/dir/file%20+', '.bak'],
    'descendant' => ['archive', 'archive/dir/file%20+', '/child'],
]);

it('accepts a confirmed empty listing without Contents', function (): void {
    $this->client->expects('listObjectsV2')->andReturn(collect([
        'Prefix' => 'archive/file', 'KeyCount' => 0, 'IsTruncated' => false,
    ]));

    expect($this->reader->find('file'))->toBeNull();
});

it('rejects unreliable lookup evidence', function (array $page): void {
    $this->client->expects('listObjectsV2')->andReturn(collect($page));

    expect(fn () => $this->reader->find('file'))->toThrow(RuntimeException::class);
})->with(function (): Generator {
    $empty = ['Prefix' => 'archive/file', 'KeyCount' => 0, 'IsTruncated' => false];
    $entry = ['Key' => 'archive/file', 'Size' => 0, 'ETag' => '"tag"'];
    $one = ['KeyCount' => 1, 'Contents' => [$entry]] + $empty;

    foreach (array_keys($empty) as $field) {
        yield "missing $field" => [array_diff_key($empty, [$field => true])];
    }
    yield 'wrong prefix' => [['Prefix' => 'archive/'] + $empty];
    yield 'failed request' => [['@metadata' => ['statusCode' => 404]] + $empty];
    yield 'skipped keys' => [['StartAfter' => 'archive/file'] + $empty];
    yield 'truncated empty page' => [['IsTruncated' => true, 'NextContinuationToken' => 'more'] + $empty];
    yield 'missing token' => [['IsTruncated' => true] + $one];
    yield 'incorrect count' => [['KeyCount' => 0] + $one];
    yield 'multiple keys' => [['KeyCount' => 2, 'Contents' => [$entry, $entry]] + $empty];
    foreach ([
        ['Key' => 'archive/earlier'], ['Key' => 'archive/later'], ['ETag' => null],
        ['Size' => -1], ['Size' => PHP_INT_MAX.'0'], ['Key' => 'archive/file2', 'ETag' => 'bad'],
    ] as $changes) {
        yield [['Contents' => [$changes + $entry]] + $one];
    }
});

it('never treats a provider 404 as proof of absence', function (): void {
    $this->client->expects('listObjectsV2')->andThrow(new RuntimeException('Not Found', 404));

    expect(fn () => $this->reader->find('file'))->toThrow(RuntimeException::class, 'Unable to list S3 inventory.');
});

it('only reads conditional HEAD and tags unless content verification is requested', function (): void {
    $head = $this->head + ['CacheControl' => 'private', 'ContentDisposition' => 'attachment'];
    $this->client->expects('headObject')->with($this->conditional)->ordered()->andReturn(collect($head));
    $this->client->expects('getObjectTagging')->with($this->object)->ordered()->andReturn(collect(['TagSet' => []]));

    $evidence = $this->reader->inspect('file', $this->listed, false, 4);

    expect($evidence->headers)->toBe([
        'ContentType' => 'application/octet-stream',
        'CacheControl' => 'private',
        'ContentDisposition' => 'attachment',
    ])->and($evidence->metadata)->toBe(['batch' => '7', 'source' => 'import'])
        ->and($evidence->checksum)->toBeNull();
});

it('streams a conditional GET without decoding and hashes the raw bytes', function (string $root, string $key): void {
    $reader = new S3BucketReader($this->client, 'bucket', $root);
    $object = ['Bucket' => 'bucket', 'Key' => $key];
    $conditional = $object + ['IfMatch' => '"opaque-2"'];
    $bytes = "\x00\xff\r\n";
    $body = Mockery::mock(StreamInterface::class);
    $body->expects('read')->with(4)->andReturn($bytes);
    $body->expects('eof')->andReturn(true);
    $body->expects('close');
    $this->client->expects('headObject')->with($conditional + ['@http' => ['decode_content' => false]])->ordered()->andReturn(collect($this->head));
    $this->client->expects('getObjectTagging')->with($object)->ordered()->andReturn(collect(['TagSet' => []]));
    $this->client->expects('getObject')->with($conditional + [
        '@http' => ['stream' => true, 'decode_content' => false],
    ])->ordered()->andReturn(collect([
        'Body' => $body, 'ContentLength' => 4, 'Metadata' => ['batch' => '7', 'source' => 'import'],
    ] + $this->head));

    $evidence = $reader->inspect('/a/../b%20+', $this->listed, true, 4);

    expect($evidence->checksum)->toBe(hash('sha256', $bytes));
})->with([
    'bucket root' => ['', '/a/../b%20+'],
    'raw prefix' => ['a+b%20//archive', 'a+b%20//archive//a/../b%20+'],
]);

it('counts the root and separator toward the key byte limit', function (): void {
    $path = str_repeat('é', 508);

    expect($this->reader->fits($path))->toBeTrue()
        ->and($this->reader->fits($path.'x'))->toBeFalse();
});

it('skips objects without a usable listed ETag before any reads', function (?string $etag): void {
    expect($this->reader->inspect('file', new ListedObject(4, $etag), true, 4))->toBeNull();
})->with([null, '', 'unquoted', '""', "\"bad\nvalue\""]);

it('skips unsupported HEAD attributes before reading tags or content', function (string $name, string $value): void {
    $this->client->expects('headObject')->with($this->conditional)
        ->andReturn(collect([$name => $value] + $this->head));

    expect($this->reader->inspect('file', $this->listed, true, 4))->toBeNull();
})->with([
    ['Expires', 'Wed, 21 Oct 2037 07:28:00 GMT'],
    ['Expiration', 'expiry-date="Wed, 21 Oct 2037 07:28:00 GMT"'],
    ['TagCount', '1'],
    ['WebsiteRedirectLocation', '/elsewhere'],
    ['ServerSideEncryption', 'AES256'],
    ['SSECustomerAlgorithm', 'AES256'],
]);

it('requires an explicitly empty tag set even when HEAD reports zero tags', function (array $tags): void {
    $this->client->expects('headObject')->with($this->conditional)->andReturn(collect($this->head + ['TagCount' => 0]));
    $this->client->expects('getObjectTagging')->with($this->object)->andReturn(collect($tags));

    expect($this->reader->inspect('file', $this->listed, true, 4))->toBeNull();
})->with([
    'tagged' => [['TagSet' => [['Key' => 'type', 'Value' => 'sample']]]],
    'missing tag set' => [[]],
]);

it('invalidates the scan when HEAD disagrees with the listing', function (array $changes): void {
    $this->client->expects('headObject')->with($this->conditional)
        ->andReturn(collect($changes + $this->head)->filter());

    expect(fn () => $this->reader->inspect('file', $this->listed, true, 4))
        ->toThrow(RuntimeException::class, 'Object changed during assessment.');
})->with([
    'stale ETag' => [['ETag' => '"other"']],
    'absent ETag' => [['ETag' => null]],
    'changed size' => [['ContentLength' => 5]],
]);

it('invalidates the scan when GET differs from HEAD', function (array $changes, string $message): void {
    $body = Mockery::mock(StreamInterface::class);
    $body->allows('read')->andReturn('data');
    $body->allows('eof')->andReturn(true);
    $body->expects('close');
    $this->client->expects('headObject')->andReturn(collect($this->head));
    $this->client->expects('getObjectTagging')->andReturn(collect(['TagSet' => []]));
    $this->client->expects('getObject')->andReturn(collect($changes + ['Body' => $body] + $this->head)->filter());

    expect(fn () => $this->reader->inspect('file', $this->listed, true, 4))
        ->toThrow(RuntimeException::class, $message);
})->with([
    'stale ETag' => [['ETag' => '"other"'], 'Object changed during assessment.'],
    'absent ETag' => [['ETag' => null], 'Object changed during assessment.'],
    'changed size' => [['ContentLength' => 5], 'Object changed during assessment.'],
    'same ETag, changed header' => [['ContentType' => 'text/plain'], 'Object attributes changed during assessment.'],
    'same ETag, changed metadata' => [['Metadata' => ['batch' => '8', 'source' => 'import']], 'Object attributes changed during assessment.'],
]);
