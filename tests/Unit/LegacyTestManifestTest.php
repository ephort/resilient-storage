<?php

use Symfony\Component\Process\Process;

it('limits legacy test exceptions to approved IDs and preserves audit reporting', function (array $sourceManifest): void {
    // Arrange
    $source = tempnam(sys_get_temp_dir(), 'legacy-source-');
    $target = tempnam(sys_get_temp_dir(), 'legacy-target-');
    $contents = json_encode($sourceManifest, JSON_THROW_ON_ERROR);
    file_put_contents($source, $contents);

    try {
        // Act
        $process = new Process([PHP_BINARY, dirname(__DIR__, 2).'/.github/scripts/legacy-test-manifest.php', $source, $target]);
        $process->mustRun();
        $manifest = json_decode(file_get_contents($target), true, flags: JSON_THROW_ON_ERROR);

        // Assert
        $advisories = $manifest['config']['policy']['advisories'];
        expect(file_get_contents($source))->toBe($contents)
            ->and($manifest['require']['laravel/framework'])->toBe('^11.48')
            ->and($advisories['block'])->toBeTrue()
            ->and($advisories['audit'])->toBe('fail')
            ->and(array_keys($advisories['ignore-id']))->toBe([
                'PKSA-b41t-wbzk-9q51',
                'PKSA-d5tc-s1qs-h781',
                'PKSA-m5cs-t1y6-qpcs',
                'PKSA-3r5d-mb8f-1qw9',
                'PKSA-mdq4-51ck-6kdq',
                'PKSA-yxbx-3c9s-cjt9',
                'PKSA-nbbk-znnv-3y2b',
                'PKSA-273f-gxck-7gpy',
                'PKSA-4zx3-v5y3-4kd2',
                'PKSA-c3qv-pyjx-rn63',
                'PKSA-zqv1-wb2k-m778',
                'PKSA-6gnv-zb3x-x4nv',
                'PKSA-nrwf-drgv-dtyn',
                'PKSA-7fhc-d1t3-wccc',
                'PKSA-4wqj-2k6d-zyg3',
                'PKSA-3x2y-3rbt-8qtd',
                'PKSA-xggw-63vc-6cjz',
                'PKSA-zz6c-99qn-3hnd',
                'PKSA-2jm5-zg8t-gmsk',
                'PKSA-gzfy-jkc7-87gz',
                'PKSA-z7tc-rpn4-1cc2',
                'PKSA-ttj4-387d-f4dg',
                'PKSA-ckqv-7yzv-gvdp',
                'PKSA-qvhs-ry2j-51w5',
                'PKSA-16fm-tg19-kz9f',
                'PKSA-3hwq-8887-7jyg',
                'PKSA-5dj2-fd25-jhbd',
                'PKSA-72qz-99bg-gc1h',
                'PKSA-7567-ypy7-f3yn',
                'PKSA-8xww-thk8-8pd2',
                'PKSA-9k58-88tz-n56v',
                'PKSA-h3t8-9js4-fnmt',
                'PKSA-sgm8-1xcp-bj7c',
                'PKSA-sr9t-nhyt-2gqs',
                'PKSA-t3j2-z489-s8s7',
                'PKSA-wc5q-4dzj-9kcd',
                'PKSA-xdzw-wz88-g4fr',
            ])
            ->and($advisories)->not->toHaveKey('ignore');

        foreach ($advisories['ignore-id'] as $exception) {
            expect($exception)->toHaveKeys(['on-audit', 'reason'])
                ->and($exception['on-audit'])->toBeFalse()
                ->and($exception)->not->toHaveKey('on-block');
        }
    } finally {
        unlink($source);
        unlink($target);
    }
})->with([
    'package suite' => [['name' => 'ephort/resilient-storage', 'require' => ['php' => '^8.3']]],
    'blank Laravel 11' => [['name' => 'laravel/laravel', 'require' => ['laravel/framework' => '^11.0']]],
]);

it('rejects legacy exceptions for other applications and supported-framework fixtures', function (array $sourceManifest): void {
    // Arrange
    $source = tempnam(sys_get_temp_dir(), 'legacy-source-');
    $target = tempnam(sys_get_temp_dir(), 'legacy-target-');
    file_put_contents($source, json_encode($sourceManifest, JSON_THROW_ON_ERROR));

    try {
        // Act
        $process = new Process([PHP_BINARY, dirname(__DIR__, 2).'/.github/scripts/legacy-test-manifest.php', $source, $target]);
        $process->run();

        // Assert
        expect($process->isSuccessful())->toBeFalse()
            ->and(file_get_contents($target))->toBe('');
    } finally {
        unlink($source);
        unlink($target);
    }
})->with([
    'consumer application' => [['name' => 'example/consumer', 'require' => ['laravel/framework' => '^11.0']]],
    'Laravel 12 fixture' => [['name' => 'laravel/laravel', 'require' => ['laravel/framework' => '^12.0']]],
    'Laravel 13 fixture' => [['name' => 'laravel/laravel', 'require' => ['laravel/framework' => '^13.0']]],
]);

it('refuses to overwrite the source manifest with legacy exceptions', function (): void {
    // Arrange
    $source = tempnam(sys_get_temp_dir(), 'legacy-source-');
    $contents = json_encode(['name' => 'ephort/resilient-storage'], JSON_THROW_ON_ERROR);
    file_put_contents($source, $contents);

    try {
        // Act
        $process = new Process([PHP_BINARY, dirname(__DIR__, 2).'/.github/scripts/legacy-test-manifest.php', $source, $source]);
        $process->run();

        // Assert
        expect($process->isSuccessful())->toBeFalse()
            ->and(file_get_contents($source))->toBe($contents);
    } finally {
        unlink($source);
    }
});
