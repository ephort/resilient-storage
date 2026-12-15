<?php

// Add this dedicated connection to config/queue.php's 'connections' array.
// Do not change the application's default connection or existing workers.
return [
    'storage-redis' => [
        'driver' => 'redis',
        'connection' => 'default',
        'queue' => 'storage-replication',
        'retry_after' => 1200,
        'block_for' => 5,
        'after_commit' => false,
    ],
];
