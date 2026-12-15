<?php

use Carbon\CarbonImmutable;

beforeEach(function (): void {
    $path = sys_get_temp_dir().'/resilient-storage-prune-command-'.bin2hex(random_bytes(8));
    mkdir($path);
    config()->set('resilient-storage.spool.path', $path);
});

afterEach(function (): void {
    $path = config('resilient-storage.spool.path');
    @chmod($path, 0755);

    foreach (glob($path.'/*') ?: [] as $file) {
        @unlink($file);
    }

    @rmdir($path);
});

it('removes abandoned temporary files using the requested age', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 15:00:00');
    setStorageTestNow($now);
    $file = config('resilient-storage.spool.path').'/resilient-abandoned';
    file_put_contents($file, 'abandoned');
    touch($file, $now->subHours(3)->getTimestamp());

    // Act
    $this->artisan('resilient-storage:prune-temp', ['--hours' => 2])
        ->expectsOutputToContain('Removed 1 temporary file(s) using 9 bytes.')
        ->assertSuccessful();

    // Assert
    expect(is_file($file))->toBeFalse();
});
