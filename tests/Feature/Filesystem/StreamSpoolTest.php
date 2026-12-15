<?php

use Ephort\ResilientStorage\Filesystem\ReplayableContent;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;

beforeEach(function (): void {
    $spoolPath = sys_get_temp_dir().'/resilient-storage-tests-'.bin2hex(random_bytes(8));

    config()->set([
        'resilient-storage.spool.path' => $spoolPath,
        'resilient-storage.spool.max_object_size' => 16,
    ]);
});

afterEach(function (): void {
    $spoolPath = config('resilient-storage.spool.path');

    foreach (glob($spoolPath.'/*') ?: [] as $file) {
        @unlink($file);
    }

    @rmdir($spoolPath);
});

it('replays string content through fresh stream handles', function (): void {
    // Arrange
    $content = ReplayableContent::fromString('replay me');

    // Act
    $first = $content->openStream();
    $firstContents = stream_get_contents($first);
    $second = $content->openStream();
    $secondContents = stream_get_contents($second);

    // Assert
    expect($content->size())->toBe(9)
        ->and($content->checksum())->toBe(hash('sha256', 'replay me'))
        ->and($first)->not->toBe($second)
        ->and($firstContents)->toBe('replay me')
        ->and($secondContents)->toBe('replay me');

    fclose($first);
    fclose($second);
});

it('spools a non-seekable stream without taking caller ownership', function (): void {
    // Arrange
    [$reader, $writer] = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
    fwrite($writer, 'non-seekable');
    fclose($writer);

    // Act
    $content = (new TemporaryStreamSpool)->spool($reader);
    $first = $content->openStream();
    $second = $content->openStream();

    // Assert
    expect(stream_get_meta_data($reader)['seekable'])->toBeFalse()
        ->and(is_resource($reader))->toBeTrue()
        ->and($content->size())->toBe(12)
        ->and($content->checksum())->toBe(hash('sha256', 'non-seekable'))
        ->and($first)->not->toBe($second)
        ->and(stream_get_contents($first))->toBe('non-seekable')
        ->and(stream_get_contents($second))->toBe('non-seekable')
        ->and(glob(config('resilient-storage.spool.path').'/*'))->toHaveCount(1);

    fclose($reader);
    fclose($first);
    fclose($second);
});

it('accepts content at the exact configured byte limit', function (): void {
    // Arrange
    $stream = fopen('php://temp', 'w+b');
    fwrite($stream, str_repeat('x', 16));
    rewind($stream);

    // Act
    $content = (new TemporaryStreamSpool)->spool($stream);
    $replay = $content->openStream();

    // Assert
    expect($content->size())->toBe(16)
        ->and(stream_get_contents($replay))->toBe(str_repeat('x', 16));

    fclose($stream);
    fclose($replay);
});

it('rejects content over the limit and removes the partial file', function (): void {
    // Arrange
    $stream = fopen('php://temp', 'w+b');
    fwrite($stream, str_repeat('x', 17));
    rewind($stream);

    // Act
    $spool = fn () => (new TemporaryStreamSpool)->spool($stream);

    // Assert
    expect($spool)->toThrow(RuntimeException::class, 'exceeds the configured maximum size')
        ->and(is_resource($stream))->toBeTrue()
        ->and(glob(config('resilient-storage.spool.path').'/*'))->toBe([]);

    fclose($stream);
});

it('rejects invalid streams and non-positive size limits', function (): void {
    // Arrange
    $spool = new TemporaryStreamSpool;
    $stream = fopen('php://temp', 'w+b');

    // Act
    $invalidStream = fn () => $spool->spool('not a stream');
    config()->set('resilient-storage.spool.max_object_size', 0);
    $invalidLimit = fn () => $spool->spool($stream);

    // Assert
    expect($invalidStream)->toThrow(InvalidArgumentException::class, 'open stream resource')
        ->and($invalidLimit)->toThrow(InvalidArgumentException::class, 'positive integer')
        ->and(is_resource($stream))->toBeTrue();

    fclose($stream);
});

it('cleans owned temporary files explicitly and on destruction', function (): void {
    // Arrange
    $firstStream = fopen('php://temp', 'w+b');
    fwrite($firstStream, 'first');
    rewind($firstStream);
    $first = (new TemporaryStreamSpool)->spool($firstStream);
    $secondStream = fopen('php://temp', 'w+b');
    fwrite($secondStream, 'second');
    rewind($secondStream);
    $second = (new TemporaryStreamSpool)->spool($secondStream);

    // Act
    $first->cleanup();
    $first->cleanup();
    unset($second);
    gc_collect_cycles();

    // Assert
    expect(glob(config('resilient-storage.spool.path').'/*'))->toBe([])
        ->and(is_resource($firstStream))->toBeTrue()
        ->and(is_resource($secondStream))->toBeTrue();

    fclose($firstStream);
    fclose($secondStream);
});
