<?php

use Ephort\ResilientStorage\Adoption\ListedObject;
use Ephort\ResilientStorage\Adoption\S3BucketReader;
use Ephort\ResilientStorage\Adoption\VerificationPage;

beforeEach(function (): void {
    $this->sourceClient = Mockery::mock();
    $this->targetClient = Mockery::mock();
    $this->source = new S3BucketReader($this->sourceClient, 'bucket', 'src');
    $this->target = new S3BucketReader($this->targetClient, 'bucket', 'dst');
    $this->listing = function (string $root, ?string $after, array $entries): void {
        $client = $root === 'src' ? $this->sourceClient : $this->targetClient;
        $args = ['Bucket' => 'bucket', 'Prefix' => $root.'/', 'MaxKeys' => 3];
        if ($after !== null) {
            $args['StartAfter'] = $root.'/'.$after;
        }
        $contents = [];
        foreach ($entries as $entry) {
            [$path, $size, $etag] = is_string($entry) ? [$entry, 4, '"'.$root.'"'] : $entry;
            $contents[] = ['Key' => $root.'/'.$path, 'Size' => $size, 'ETag' => $etag];
        }
        $client->expects('listObjectsV2')->with($args)->andReturn(collect([
            'IsTruncated' => false, 'Contents' => $contents, 'KeyCount' => count($contents), 'Prefix' => $root.'/',
        ]));
    };
});

it('resumes at the last consumed key on each side across unequal short pages', function (): void {
    $reserved = '.resilient-storage/probe';
    ($this->listing)('src', null, [[$reserved, 0, null]]);
    ($this->listing)('dst', null, ['0', 'a']);
    $page = VerificationPage::next($this->source, $this->target, null, null, 3);
    expect($page->complete)->toBeFalse()
        ->and($page->pairs)->toBe([])
        ->and($page->sourceCursor)->toBe($reserved)
        ->and($page->targetCursor)->toBeNull();

    ($this->listing)('src', $reserved, ['0', 'a']);
    ($this->listing)('dst', null, ['0']);
    $page = VerificationPage::next($this->source, $this->target, $page->sourceCursor, $page->targetCursor, 3);
    expect($page->complete)->toBeFalse()
        ->and($page->pairs)->toEqual([[
            'path' => '0', 'source' => new ListedObject(4, '"src"'), 'target' => new ListedObject(4, '"dst"'),
        ]]);

    ($this->listing)('src', '0', ['a']);
    ($this->listing)('dst', '0', ['a']);
    $page = VerificationPage::next($this->source, $this->target, $page->sourceCursor, $page->targetCursor, 3);
    expect($page->complete)->toBeFalse()->and(array_column($page->pairs, 'path'))->toBe(['a']);

    ($this->listing)('src', 'a', []);
    ($this->listing)('dst', 'a', []);
    $page = VerificationPage::next($this->source, $this->target, $page->sourceCursor, $page->targetCursor, 3);
    expect($page->complete)->toBeTrue()->and($page->pairs)->toBe([])
        ->and($page->sourceCursor)->toBe('a')->and($page->targetCursor)->toBe('a');
});

it('consumes trailing reserved keys even when the other disk is empty', function (): void {
    ($this->listing)('src', null, []);
    ($this->listing)('dst', null, ['.resilient-storage', '.resilient-storage/probe']);

    $page = VerificationPage::next($this->source, $this->target, null, null, 3);
    expect($page->complete)->toBeFalse()->and($page->pairs)->toBe([])
        ->and($page->sourceCursor)->toBeNull()->and($page->targetCursor)->toBe('.resilient-storage/probe');
});

it('rejects mismatched or unsupported pairs without exposing object details', function (array $source, array $target): void {
    ($this->listing)('src', null, $source);
    ($this->listing)('dst', null, $target);

    expect(fn () => VerificationPage::next($this->source, $this->target, null, null, 3))
        ->toThrow(RuntimeException::class, 'Object inventories could not be verified.');
})->with([
    'case differs' => [['secret'], ['Secret']],
    'numeric spelling differs' => [['01'], ['1']],
    'size differs' => [['secret'], [['secret', 5, '"tag"']]],
    'invalid path' => [['secret//file'], ['secret//file']],
    'missing source condition' => [[['secret', 4, null]], ['secret']],
    'invalid target condition' => [['secret'], [['secret', 4, 'private']]],
]);

it('rejects extra objects on either disk without exposing keys', function (array $source, array $target): void {
    ($this->listing)('src', null, $source);
    ($this->listing)('dst', null, $target);

    expect(fn () => VerificationPage::next($this->source, $this->target, null, null, 3))
        ->toThrow(RuntimeException::class, 'Unexpected object in verification inventory.');
})->with([
    'source only' => [['secret'], []],
    'target only' => [[], ['.resilient-storage/probe', '.resilient-storage2/secret']],
]);
