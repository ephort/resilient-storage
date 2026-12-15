<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;

beforeEach(function (): void {
    $path = sys_get_temp_dir().'/resilient-storage-prune-safety-'.bin2hex(random_bytes(8));
    mkdir($path);
    config()->set('resilient-storage.spool.path', $path);
});

afterEach(function (): void {
    $path = config('resilient-storage.spool.path');
    @chmod($path, 0755);

    foreach (glob($path.'/*') ?: [] as $entry) {
        is_dir($entry) && ! is_link($entry) ? @rmdir($entry) : @unlink($entry);
    }

    @rmdir($path);
});

it('prunes only old regular spool files and leaves unrelated entries untouched', function (): void {
    // Arrange
    $path = config('resilient-storage.spool.path');
    $cutoff = CarbonImmutable::parse('2026-09-11 12:00:00');
    $oldSpool = $path.'/resilient-old';
    $freshSpool = $path.'/resilient-fresh';
    $unrelated = $path.'/application-data';
    $directory = $path.'/resilient-directory';
    $target = $path.'/external-target';
    $link = $path.'/resilient-link';
    file_put_contents($oldSpool, 'old');
    file_put_contents($freshSpool, 'fresh');
    file_put_contents($unrelated, 'keep');
    mkdir($directory);
    file_put_contents($target, 'target');
    symlink($target, $link);
    touch($oldSpool, $cutoff->subSecond()->getTimestamp());
    touch($freshSpool, $cutoff->addSecond()->getTimestamp());
    touch($unrelated, $cutoff->subDay()->getTimestamp());

    // Act
    $result = (new TemporaryStreamSpool)->pruneOlderThan($cutoff);

    // Assert
    expect($result->files)->toBe(1)
        ->and($result->bytes)->toBe(3)
        ->and($result->failures)->toBe(0)
        ->and(is_file($oldSpool))->toBeFalse()
        ->and(is_file($freshSpool))->toBeTrue()
        ->and(is_file($unrelated))->toBeTrue()
        ->and(is_dir($directory))->toBeTrue()
        ->and(is_link($link))->toBeTrue()
        ->and(file_get_contents($target))->toBe('target');
});

it('reports old spool files that cannot be removed', function (): void {
    // Arrange
    $path = config('resilient-storage.spool.path');
    $cutoff = CarbonImmutable::parse('2026-09-11 12:00:00');
    $file = $path.'/resilient-undeletable';
    file_put_contents($file, 'stale');
    touch($file, $cutoff->subSecond()->getTimestamp());
    chmod($path, 0555);

    try {
        // Act
        $result = (new TemporaryStreamSpool)->pruneOlderThan($cutoff);
    } finally {
        chmod($path, 0755);
    }

    // Assert
    expect($result->files)->toBe(0)
        ->and($result->bytes)->toBe(0)
        ->and($result->failures)->toBe(1)
        ->and(is_file($file))->toBeTrue();
});
