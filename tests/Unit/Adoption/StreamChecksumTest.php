<?php

use Ephort\ResilientStorage\Adoption\StreamChecksum;
use Psr\Http\Message\StreamInterface;

it('hashes binary data in bounded reads even when a read returns fewer bytes', function (): void {
    $chunk = str_repeat("\x00\xff", 32768);
    $body = Mockery::mock(StreamInterface::class);
    $body->expects('read')->with(65536)->twice()->andReturn('0', $chunk);
    $body->expects('read')->with(2)->andReturn('ab');
    $body->expects('eof')->twice()->andReturn(false, true);
    $body->expects('read')->with(1)->andReturn('');
    $body->expects('close');

    expect((new StreamChecksum)->sha256($body, 65539, 65539))->toBe(hash('sha256', '0'.$chunk.'ab'));
});

it('verifies empty objects at a zero byte limit', function (bool $alreadyAtEnd): void {
    $body = Mockery::mock(StreamInterface::class);
    if ($alreadyAtEnd) {
        $body->expects('eof')->andReturn(true);
        $body->shouldNotReceive('read');
    } else {
        $body->expects('eof')->twice()->andReturn(false, true);
        $body->expects('read')->with(1)->andReturn('');
    }
    $body->expects('close');

    expect((new StreamChecksum)->sha256($body, 0, 0))->toBe(hash('sha256', ''));
})->with([true, false]);

it('closes without reading invalid or oversized declarations', function (int $expected, int $limit): void {
    $body = Mockery::mock(StreamInterface::class);
    $body->shouldNotReceive('read', 'eof');
    $body->expects('close');

    expect(fn () => (new StreamChecksum)->sha256($body, $expected, $limit))
        ->toThrow(RuntimeException::class, 'Unable to verify object checksum.');
})->with([[-1, 10], [0, -1], [11, 10]]);

it('rejects short, stalled or oversized reads', function (string $last, bool $eof): void {
    $body = Mockery::mock(StreamInterface::class);
    $body->expects('read')->with(4)->andReturn('ab');
    $body->expects('read')->with(2)->andReturn($last);
    $body->allows('eof')->andReturn($eof);
    $body->expects('close');

    expect(fn () => (new StreamChecksum)->sha256($body, 4, 10))
        ->toThrow(RuntimeException::class, 'Unable to verify object checksum.');
})->with(['short' => ['', true], 'stalled' => ['', false], 'overread' => ['cde', false]]);

it('rejects trailing data or a stalled EOF probe after at most one extra byte', function (int $size, string $probe): void {
    $body = Mockery::mock(StreamInterface::class);
    if ($size > 0) {
        $body->expects('read')->with($size)->andReturn('ab');
    }
    $body->allows('eof')->andReturn(false);
    $body->expects('read')->with(1)->andReturn($probe);
    $body->expects('close');

    expect(fn () => (new StreamChecksum)->sha256($body, $size, $size))
        ->toThrow(RuntimeException::class, 'Unable to verify object checksum.');
})->with([[0, '0'], [2, 'x'], [0, ''], [2, '']]);

it('sanitizes stream failures including close errors without chaining', function (string $failure): void {
    $body = Mockery::mock(StreamInterface::class);
    $body->expects('read')->with(1)->andReturnUsing(function () use ($failure): string {
        if ($failure === 'read' || $failure === 'both') {
            throw new RuntimeException('secret read');
        }

        return 'x';
    });
    if ($failure === 'eof') {
        $body->expects('eof')->andThrow(new Error('secret eof'));
    } elseif ($failure === 'close') {
        $body->expects('eof')->andReturn(true);
    }
    $close = $body->expects('close');
    if ($failure === 'close' || $failure === 'both') {
        $close->andThrow(new RuntimeException('secret close'));
    }

    expect(fn () => (new StreamChecksum)->sha256($body, 1, PHP_INT_MAX))
        ->toThrow(function (RuntimeException $error): void {
            expect($error->getMessage())->toBe('Unable to verify object checksum.')
                ->and($error->getPrevious())->toBeNull();
        });
})->with(['read', 'eof', 'close', 'both']);
