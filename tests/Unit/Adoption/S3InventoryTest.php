<?php

use Ephort\ResilientStorage\Adoption\S3Inventory;

it('resumes one request at a time from raw paths until an empty confirmation', function (): void {
    $calls = [];
    $list = function (array $args) use (&$calls): array {
        $calls[] = $args;

        return match (count($calls)) {
            1 => ['IsTruncated' => true, 'NextContinuationToken' => 'opaque', 'Contents' => [
                ['Key' => 'root/', 'Size' => 0],
                ['Key' => 'root//a/../b%20+', 'Size' => '3', 'ETag' => '"tag"'],
            ]],
            2 => ['IsTruncated' => false, 'Contents' => [['Key' => 'root/0', 'Size' => 1]]],
            3 => ['IsTruncated' => false],
        };
    };

    $inventory = new S3Inventory;
    $first = $inventory->page($list, 'bucket', '//root//', null, 2);
    expect(array_column($first, 'path'))->toBe(['', '/a/../b%20+'])
        ->and($first[1]['object']->size)->toBe(3)
        ->and($first[1]['object']->etag)->toBe('"tag"');

    $last = $inventory->page($list, 'bucket', 'root', $first[1]['path'], 2);
    expect($last[0]['path'])->toBe('0')
        ->and($inventory->page($list, 'bucket', 'root', $last[0]['path'], 2))->toBe([]);

    $args = ['Bucket' => 'bucket', 'Prefix' => 'root/', 'MaxKeys' => 2];
    expect($calls)->toBe([$args, $args + ['StartAfter' => 'root//a/../b%20+'], $args + ['StartAfter' => 'root/0']]);
});

it('rejects ignored checkpoints and byte-order regressions', function (string $after, string $next): void {
    $list = fn () => ['IsTruncated' => false, 'Contents' => [['Key' => 'root/'.$next, 'Size' => 0]]];

    expect(fn () => (new S3Inventory)->page($list, 'bucket', 'root', $after, 500))
        ->toThrow(RuntimeException::class, 'Unable to list S3 inventory.');
})->with([['', ''], ['2', '2'], ['2', '10']]);

it('rejects invalid page limits before listing', function (int $limit): void {
    expect(fn () => (new S3Inventory)->page(fn () => [], 'bucket', '', null, $limit))
        ->toThrow(InvalidArgumentException::class);
})->with([-1, 0, 501]);

it('rejects more objects than requested', function (): void {
    $list = fn () => ['IsTruncated' => false, 'Contents' => [['Key' => 'a', 'Size' => 0], ['Key' => 'b', 'Size' => 0]]];

    expect(fn () => (new S3Inventory)->page($list, 'bucket', '', null, 1))->toThrow(RuntimeException::class);
});

it('lists lazily and preserves raw relative keys across pages', function (): void {
    $calls = [];
    $list = function (array $args) use (&$calls): array {
        $calls[] = $args;

        return match (count($calls)) {
            1 => [
                'IsTruncated' => true,
                'NextContinuationToken' => '0',
                'Contents' => [
                    ['Key' => 'root/', 'Size' => '0', 'ETag' => '"opaque"'],
                    ['Key' => 'root/.resilient-storage/private', 'Size' => 1],
                    ['Key' => 'root//a/../b%20+', 'Size' => 2],
                    ['Key' => 'root/10', 'Size' => '3'],
                ],
            ],
            2 => [
                'IsTruncated' => false,
                'Contents' => [
                    ['Key' => 'root/2', 'Size' => 4],
                    ['Key' => 'root/dir/', 'Size' => 0],
                ],
            ],
        };
    };

    $objects = (new S3Inventory)->objects($list, 'bucket', '//root//');
    expect($calls)->toBe([]);
    $args = ['Bucket' => 'bucket', 'Prefix' => 'root/', 'MaxKeys' => 500];
    expect($objects->key())->toBe('')->and($objects->current()->etag)->toBe('"opaque"')->and($calls)->toBe([$args]);

    $pairs = [];
    foreach ($objects as $key => $object) {
        $pairs[] = [$key, $object->size];
    }

    expect($calls)->toBe([$args, $args + ['ContinuationToken' => '0']])
        ->and($pairs)->toBe([
            ['', 0], ['.resilient-storage/private', 1], ['/a/../b%20+', 2],
            ['10', 3], ['2', 4], ['dir/', 0],
        ]);
});

it('allows an empty bucket without Contents', function (): void {
    $objects = (new S3Inventory)->objects(fn (array $args) => [
        'IsTruncated' => false, 'Prefix' => $args['Prefix'], 'KeyCount' => 0,
    ], 'bucket', '/');

    expect(iterator_to_array($objects))->toBe([]);
});

it('rejects malformed or incomplete listings without exposing response data', function (mixed $page): void {
    $objects = (new S3Inventory)->objects(fn () => $page, 'bucket', 'root');

    expect(fn () => iterator_to_array($objects))->toThrow(RuntimeException::class, 'Unable to list S3 inventory.');
})->with(function (): Generator {
    $object = ['Key' => 'root/private', 'Size' => 1];
    $last = ['IsTruncated' => false];
    $more = ['IsTruncated' => true, 'Contents' => [$object]];

    yield 'invalid result' => [null];
    yield 'missing truncation flag' => [[]];
    yield 'invalid flag' => [['IsTruncated' => 'false']];
    yield 'wrong prefix' => [$last + ['Prefix' => 'other/']];
    yield 'missing objects' => [$last + ['KeyCount' => 1]];
    yield 'null contents' => [$last + ['Contents' => null]];
    yield 'not a list' => [$last + ['Contents' => $object]];
    yield 'oversized page' => [$last + ['Contents' => array_map(
        fn (int $i) => ['Key' => "root/$i", 'Size' => 0], range(100, 600)
    )]];
    yield 'duplicate' => [$last + ['Contents' => [$object, $object]]];
    yield 'missing token' => [$more];
    yield 'blank token' => [$more + ['NextContinuationToken' => ' ']];
    yield 'invalid token' => [$more + ['NextContinuationToken' => 1]];
    yield 'unexpected token' => [$last + ['NextContinuationToken' => 'secret']];
    yield 'empty truncated page' => [['IsTruncated' => true, 'NextContinuationToken' => 'secret']];

    foreach ([null, [], ['Key' => 'root/private'], ['Key' => 'rooted/private', 'Size' => 1],
        ['Size' => -1] + $object, ['Size' => '1.2'] + $object, ['Size' => PHP_INT_MAX.'0'] + $object,
        ['Size' => '-1'] + $object, ['Key' => 42] + $object] as $entry) {
        yield [$last + ['Contents' => [$entry]]];
    }
});

it('rejects cross-page duplicates and byte-order regressions', function (string $next): void {
    $objects = (new S3Inventory)->objects(fn (array $args) => isset($args['ContinuationToken'])
        ? ['IsTruncated' => false, 'Contents' => [['Key' => $next, 'Size' => 0]]]
        : ['IsTruncated' => true, 'NextContinuationToken' => 'secret', 'Contents' => [['Key' => '2', 'Size' => 0]]],
        'bucket', '');

    expect(fn () => iterator_to_array($objects))->toThrow(RuntimeException::class);
})->with(['2', '10']);

it('stops token cycles even when keys keep increasing', function (): void {
    $calls = 0;
    $objects = (new S3Inventory)->objects(function () use (&$calls): array {
        $calls++;

        return [
            'IsTruncated' => $calls <= 3,
            'Contents' => [['Key' => (string) $calls, 'Size' => 0]],
        ] + ($calls <= 3 ? ['NextContinuationToken' => $calls === 2 ? 'b' : 'a'] : []);
    }, 'bucket', '');

    expect(fn () => iterator_to_array($objects))->toThrow(RuntimeException::class);
    expect($calls)->toBe(3);
});

it('discards provider error details', function (): void {
    $objects = (new S3Inventory)->objects(fn () => throw new LogicException('private key and token'), 'bucket', '');

    expect(fn () => iterator_to_array($objects))->toThrow(function (RuntimeException $error): void {
        expect($error->getMessage())->toBe('Unable to list S3 inventory.')
            ->and($error->getPrevious())->toBeNull();
    });
});
