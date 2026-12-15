<?php

// This replaces only the disposable blank application's filesystem configuration.
$physical = static fn (string $role): array => [
    'driver' => 's3',
    'key' => env($role.'_S3_KEY'),
    'secret' => env($role.'_S3_SECRET'),
    'region' => env($role.'_S3_REGION'),
    'bucket' => env($role.'_S3_BUCKET'),
    'root' => env('RESILIENT_S3_ACCEPTANCE_PREFIX'),
    'endpoint' => env($role.'_S3_ENDPOINT'),
    'use_path_style_endpoint' => true,
    'throw' => true,
    'retries' => 0,
    'http' => array_filter([
        'proxy' => $role === 'PRIMARY' ? env('RESILIENT_S3_ACCEPTANCE_PROXY') : null,
        'timeout' => 5,
        'connect_timeout' => 3,
    ], static fn (mixed $value): bool => $value !== null),
];

return [
    'default' => 'local',
    'disks' => [
        'local' => ['driver' => 'local', 'root' => storage_path('app/private'), 'throw' => true],
        'acceptance-primary' => $physical('PRIMARY'),
        'acceptance-fallback' => $physical('FALLBACK'),
        'documents' => [
            'driver' => 'resilient',
            'name' => 'documents',
            'preferred' => 'acceptance-primary',
            'fallback' => 'acceptance-fallback',
        ],
    ],
];
