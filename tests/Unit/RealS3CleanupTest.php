<?php

use Illuminate\Support\Facades\Process;

it('fails closed and cleans each provider independently within its exact scope', function (string $scenario, bool $success, int $deletes): void {
    // Arrange: a subprocess SDK fake cannot contact any provider.
    $log = tempnam(sys_get_temp_dir(), 'resilient-cleanup-');
    $prefix = 'resilient-acceptance/'.str_repeat('a', 24);
    $environment = [
        'CLEANUP_TEST_CASE' => $scenario,
        'CLEANUP_TEST_LOG' => $log,
        'RESILIENT_S3_ACCEPTANCE_PREFIX' => $prefix,
    ];
    foreach (['PRIMARY', 'FALLBACK'] as $role) {
        $environment += [
            $role.'_S3_ENDPOINT' => 'https://'.strtolower($role).'.example.test',
            $role.'_S3_REGION' => 'test-region',
            $role.'_S3_BUCKET' => strtolower($role).'-test',
            $role.'_S3_KEY' => 'fixture-key',
            $role.'_S3_SECRET' => 'fixture-secret',
        ];
    }

    try {
        // Act.
        $result = Process::env($environment)->timeout(10)->run([
            PHP_BINARY, dirname(__DIR__).'/Fixtures/real-s3-cleanup-client.php', 'cleanup',
        ]);
        $operations = file_get_contents($log);

        // Assert.
        expect($result->successful())->toBe($success)
            ->and(substr_count($operations, ':delete:'))->toBe($deletes)
            ->and($operations)->toContain('PRIMARY:head', 'FALLBACK:head')
            ->and($operations)->not->toContain('delete:outside/')
            ->and($result->errorOutput())->not->toContain('fixture-secret');
        if ($scenario === 'primary-unavailable') {
            expect($operations)->toContain('FALLBACK:delete:'.$prefix.'/test.txt')
                ->and($result->errorOutput())->toContain('PRIMARY');
        }
    } finally {
        @unlink($log);
    }
})->with([
    ['normal', true, 2],
    ['primary-unavailable', false, 1],
    ['enabled', false, 0],
    ['suspended', false, 0],
    ['unknown-versioning', false, 0],
    ['unexpected-versioning', false, 0],
    ['wrong-prefix', false, 0],
]);
