<?php

use Ephort\ResilientStorage\Support\RecoverySettings;

return [
    'database' => [
        'connection' => env('RESILIENT_STORAGE_DB_CONNECTION'),
        'tables' => [
            'failover_states' => env('RESILIENT_STORAGE_FAILOVER_STATES_TABLE', 'resilient_storage_failover_states'),
            'object_states' => env('RESILIENT_STORAGE_OBJECT_STATES_TABLE', 'resilient_storage_object_states'),
            'replication_operations' => env('RESILIENT_STORAGE_REPLICATION_OPERATIONS_TABLE', 'resilient_storage_replication_operations'),
            'adoptions' => 'resilient_storage_adoptions',
            'adoption_items' => 'resilient_storage_adoption_items',
        ],
    ],

    'locks' => [
        'store' => env('RESILIENT_STORAGE_LOCK_STORE'),
        'shared' => (bool) env('RESILIENT_STORAGE_LOCK_STORE_SHARED', false),
        'prefix' => env('RESILIENT_STORAGE_LOCK_PREFIX', 'resilient-storage'),
        'wait_seconds' => (int) env('RESILIENT_STORAGE_LOCK_WAIT_SECONDS', 5),
        'ttl_seconds' => (int) env('RESILIENT_STORAGE_LOCK_TTL_SECONDS', 420),
    ],

    'queue' => [
        'connection' => env('RESILIENT_STORAGE_QUEUE_CONNECTION', 'resilient-storage'),
        'name' => env('RESILIENT_STORAGE_QUEUE', 'storage-replication'),
        'health_connection' => env('RESILIENT_STORAGE_HEALTH_QUEUE_CONNECTION'),
        'health_name' => env('RESILIENT_STORAGE_HEALTH_QUEUE', 'storage-health'),
        'max_attempts' => (int) env('RESILIENT_STORAGE_MAX_ATTEMPTS', 5),
        'contention_delay' => (int) env('RESILIENT_STORAGE_CONTENTION_DELAY', 10),
        'sweep_batch_size' => (int) env('RESILIENT_STORAGE_SWEEP_BATCH_SIZE', 100),
    ],

    // Registration only; the application must still run Laravel's scheduler.
    'maintenance' => [
        'enabled' => (bool) env('RESILIENT_STORAGE_MAINTENANCE_ENABLED', false),
    ],

    'standby' => [
        'enabled' => (bool) env('RESILIENT_STORAGE_STANDBY_ENABLED', true),
        'timeout' => (int) env('RESILIENT_STORAGE_STANDBY_TIMEOUT', 5),
    ],

    'timeouts' => [
        'connection' => (int) env('RESILIENT_STORAGE_CONNECTION_TIMEOUT', 5),
        'operation' => (int) env('RESILIENT_STORAGE_OPERATION_TIMEOUT', 30),
        'process' => (int) env('RESILIENT_STORAGE_PROCESS_TIMEOUT', 300),
        'process_idle' => (int) env('RESILIENT_STORAGE_PROCESS_IDLE_TIMEOUT', 30),
        'job' => (int) env('RESILIENT_STORAGE_JOB_TIMEOUT', 330),
        'health_job' => (int) env('RESILIENT_STORAGE_HEALTH_JOB_TIMEOUT', 1020),
        'lease' => (int) env('RESILIENT_STORAGE_LEASE_SECONDS', 390),
        'preparing_grace' => (int) env('RESILIENT_STORAGE_PREPARING_GRACE_SECONDS', 600),
    ],

    'health' => [
        'failure_threshold' => (int) env('RESILIENT_STORAGE_FAILURE_THRESHOLD', 1),
        'throttle_failure_threshold' => (int) env('RESILIENT_STORAGE_THROTTLE_FAILURE_THRESHOLD', 3),
        ...RecoverySettings::DEFAULTS,
        'recovery_threshold' => (int) env('RESILIENT_STORAGE_RECOVERY_THRESHOLD', RecoverySettings::DEFAULTS['recovery_threshold']),
        'circuit_cooldown' => (int) env('RESILIENT_STORAGE_CIRCUIT_COOLDOWN', 60),
        'probe' => null,
        'probe_prefix' => '.resilient-storage/probes',
    ],

    // Explicit provider capability declarations, keyed by physical disk. See docs/adoption.md.
    'adoption' => [
        'backends' => [],
    ],

    'visibility' => [
        'backends' => [],
    ],

    'spool' => [
        'path' => env('RESILIENT_STORAGE_SPOOL_PATH', storage_path('app/resilient-storage/tmp')),
        'max_object_size' => (int) env('RESILIENT_STORAGE_MAX_OBJECT_SIZE', 100 * 1024 * 1024),
    ],

    'retry_backoff' => [10, 30, 60, 300, 900],

    'retention' => [
        'completed_days' => (int) env('RESILIENT_STORAGE_COMPLETED_RETENTION_DAYS', 30),
        'tombstone_days' => (int) env('RESILIENT_STORAGE_TOMBSTONE_RETENTION_DAYS', 90),
        'temporary_file_hours' => (int) env('RESILIENT_STORAGE_TEMP_FILE_HOURS', 24),
        'prune_batch_size' => (int) env('RESILIENT_STORAGE_PRUNE_BATCH_SIZE', 500),
    ],

    'executor' => null,

    'automatic_failover' => (bool) env('RESILIENT_STORAGE_AUTOMATIC_FAILOVER', false),
    'automatic_failback' => (bool) env('RESILIENT_STORAGE_AUTOMATIC_FAILBACK', false),
];
