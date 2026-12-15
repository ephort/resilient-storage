<?php

// Loaded by the disposable app on every CLI and worker invocation. Only
// Laravel's clock advances; S3 signatures and network timeouts use real time.
use Carbon\CarbonImmutable;
use Illuminate\Support\Carbon;

$now = CarbonImmutable::createFromTimestampUTC((int) file_get_contents(base_path('clock')));
CarbonImmutable::setTestNow($now);
Carbon::setTestNow($now);

$backend = static fn (string $role): array => [
    'driver' => 's3',
    'key' => env('S3_ACCESS_KEY'),
    'secret' => env('S3_SECRET_KEY'),
    'region' => 'us-east-1',
    'bucket' => env($role.'_BUCKET'),
    'endpoint' => env($role.'_ENDPOINT'),
    'use_path_style_endpoint' => true,
    'throw' => true,
    'retries' => 0,
];

return [
    'default' => 'photos',
    'disks' => [
        'primary' => $backend('PRIMARY'),
        'fallback' => $backend('FALLBACK'),
        'photos' => [
            'driver' => 'resilient',
            'name' => 'photos',
            'preferred' => 'primary',
            'fallback' => 'fallback',
            'automatic_failover' => true,
            'automatic_failback' => true,
            'throw' => true,
        ],
    ],
];
