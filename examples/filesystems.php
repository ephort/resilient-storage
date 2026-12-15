<?php

// Merge these entries into config/filesystems.php's 'disks' array.
// Leave your application's default disk and local scratch disks unchanged.
$physical = static fn (string $prefix): array => [
    'driver' => 's3',
    'key' => env($prefix.'_KEY'),
    'secret' => env($prefix.'_SECRET'),
    'region' => env($prefix.'_REGION', 'us-east-1'),
    'bucket' => env($prefix.'_BUCKET'),
    'endpoint' => env($prefix.'_ENDPOINT'),
    'use_path_style_endpoint' => (bool) env($prefix.'_PATH_STYLE', false),
];

return [
    'documents-primary' => $physical('PRIMARY_S3'),
    'documents-fallback' => $physical('FALLBACK_S3'),
    'documents' => [
        'driver' => 'resilient',
        'name' => 'documents',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
        'url' => env('DOCUMENTS_PUBLIC_URL'),
        'automatic_failover' => false,
        'automatic_failback' => false,
    ],
];
