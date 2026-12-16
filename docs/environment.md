# Environment variables

Start with one example. You do not need to publish the [package configuration](../config/resilient-storage.php) or copy every default. The [reference](#package-reference) lists the settings the package reads directly.

## Minimal setup

If your app already has two private S3 disks, MySQL and Redis, add the [logical disk](installation.md#2-configure-the-backend-pair) and use the following after confirming that all web and worker processes share the same Redis cache and key namespace:

```dotenv
RESILIENT_STORAGE_LOCK_STORE=redis
RESILIENT_STORAGE_LOCK_STORE_SHARED=true
```

The shared flag declares what you verified; it does not configure Redis. This leaves scheduled maintenance and automatic switching off. Continue with [migrations, initialization and workers](installation.md#3-prepare-laravel-infrastructure-and-state).

## Production example

This example uses [examples/filesystems.php](../examples/filesystems.php), two independent private buckets and the package's Redis queues. The `PRIMARY_S3_*` and `FALLBACK_S3_*` names come from that example, not the package. Replace the sample bucket names and regions. Supply credentials through the provider chain or inject the commented key and secret pairs through your secret manager. For a custom S3 service, set its endpoint and path-style option as required.

```dotenv
PRIMARY_S3_BUCKET=example-documents-primary
PRIMARY_S3_REGION=us-east-1
# PRIMARY_S3_KEY=
# PRIMARY_S3_SECRET=
# PRIMARY_S3_ENDPOINT=https://primary.example.com
# PRIMARY_S3_PATH_STYLE=true

FALLBACK_S3_BUCKET=example-documents-fallback
FALLBACK_S3_REGION=us-west-2
# FALLBACK_S3_KEY=
# FALLBACK_S3_SECRET=
# FALLBACK_S3_ENDPOINT=https://fallback.example.com
# FALLBACK_S3_PATH_STYLE=true

RESILIENT_STORAGE_LOCK_STORE=redis
RESILIENT_STORAGE_LOCK_STORE_SHARED=true
RESILIENT_STORAGE_MAINTENANCE_ENABLED=false
RESILIENT_STORAGE_AUTOMATIC_FAILOVER=false
RESILIENT_STORAGE_AUTOMATIC_FAILBACK=false
```

Leave `DOCUMENTS_PUBLIC_URL` unset for private delivery. A public URL needs a stable application or CDN origin, not one backend's URL. Keep existing files on their original disk until you have [established managed object history](installation.md#existing-files).

[Adoption](adoption.md) adds no environment variables. Provider capabilities are explicit per-disk configuration. Size the spool and request deadlines for your largest supported object on every worker host.

### Enable maintenance

1. Verify shared locks, run migrations and initialize **each** configured logical disk. Supervise both `php artisan resilient-storage:work` and `php artisan resilient-storage:work --role=health`.
2. Remove duplicate manual maintenance events. Set `RESILIENT_STORAGE_MAINTENANCE_ENABLED=true` and run Laravel's scheduler every minute. This registers monitoring, retries and cleanup; it does not start workers or switch traffic.
3. After any configuration change, rebuild cached configuration (`php artisan config:cache`) and restart long-lived application, worker and scheduler processes. Run `php artisan resilient-storage:diagnose --no-probe` for local checks. [Full diagnostics](installation.md#5-verify-application-behavior-before-activation) also write temporary objects on both backends.

### Activate automatic switching

First confirm that probes run, replication drains and application reads, writes and deletes work. Run `php artisan resilient-storage:verify documents` for the example disk. Test outage and recovery in an isolated environment and review [operational monitoring](operations.md) before enabling production switching.

**Disk settings override global defaults.** The example file explicitly sets both switches to `false`. To opt in only `documents`, replace those two entries in its `config/filesystems.php` definition with:

```php
'automatic_failover' => env('DOCUMENTS_AUTOMATIC_FAILOVER', false),
'automatic_failback' => env('DOCUMENTS_AUTOMATIC_FAILBACK', false),
```

Then enable the desired directions independently using these application-defined variables:

```dotenv
DOCUMENTS_AUTOMATIC_FAILOVER=true
DOCUMENTS_AUTOMATIC_FAILBACK=true
```

Alternatively, omit the two disk entries to inherit `RESILIENT_STORAGE_AUTOMATIC_FAILOVER` and `RESILIENT_STORAGE_AUTOMATIC_FAILBACK`. Setting either global flag to `true` affects **every disk that inherits it**. Refresh configuration and processes as above.

Failover requires an eligible failure and a verified, ready fallback without unsafe pending work. Replication can resume after recovery even with failback disabled. Automatic return to the preferred backend requires sustained health, catch-up and verification. Turning a switch off prevents future automatic switches in that direction; it does not move traffic back.

## Package reference

Defaults below assume the shipped configuration. Omit optional values to use their defaults rather than assigning empty strings. Use unquoted `true` or `false` for booleans and whole numbers without unit suffixes for integers. Published configuration or application overrides can change which variables are read.

### Database and locks

Choose the MySQL connection and table names **before** migrating. Changing them later requires a [coordinated migration](upgrades.md).

| Variable | Type | Default | Purpose |
| --- | --- | --- | --- |
| `RESILIENT_STORAGE_DB_CONNECTION` | string | Laravel default | MySQL connection for durable state |
| `RESILIENT_STORAGE_FAILOVER_STATES_TABLE` | string | `resilient_storage_failover_states` | Disk routing and health state |
| `RESILIENT_STORAGE_OBJECT_STATES_TABLE` | string | `resilient_storage_object_states` | Current object generations |
| `RESILIENT_STORAGE_REPLICATION_OPERATIONS_TABLE` | string | `resilient_storage_replication_operations` | Durable replication work |
| `RESILIENT_STORAGE_LOCK_STORE` | string | Laravel default cache | Shared atomic lock store; supported drivers: Redis, database, DynamoDB, Memcached |
| `RESILIENT_STORAGE_LOCK_STORE_SHARED` | bool | `false` | Confirm all processes share the lock store and namespace |
| `RESILIENT_STORAGE_LOCK_PREFIX` | string | `resilient-storage` | Lock key namespace |
| `RESILIENT_STORAGE_LOCK_WAIT_SECONDS` | int, seconds | `5` | Maximum wait to acquire a lock; zero means no waiting |
| `RESILIENT_STORAGE_LOCK_TTL_SECONDS` | int, seconds | `420` | Mutation lock lifetime |

### Queues and maintenance

| Variable | Type | Default | Purpose |
| --- | --- | --- | --- |
| `RESILIENT_STORAGE_QUEUE_CONNECTION` | string | `resilient-storage` | Laravel queue connection for replication |
| `RESILIENT_STORAGE_QUEUE` | string | `storage-replication` | Replication queue name |
| `RESILIENT_STORAGE_HEALTH_QUEUE_CONNECTION` | string | Replication connection | Laravel queue connection for health work |
| `RESILIENT_STORAGE_HEALTH_QUEUE` | string | `storage-health` | Health queue name |
| `RESILIENT_STORAGE_MAX_ATTEMPTS` | int, attempts | `5` | Default worker tries and chargeable replication failure limit; health monitor jobs use one try |
| `RESILIENT_STORAGE_CONTENTION_DELAY` | int, seconds | `10` | Delay before retrying contended work |
| `RESILIENT_STORAGE_SWEEP_BATCH_SIZE` | int, operations | `100` | Batch size for recovering outstanding work |
| `RESILIENT_STORAGE_MAINTENANCE_ENABLED` | bool | `false` | Register [scheduled maintenance](#enable-maintenance) |

Five attempts means five total, not five retries. Confirmed outages and lock contention do not spend the replication failure budget. The retry backoff sequence (`10, 30, 60, 300, 900` seconds) is set in configuration, not by an environment variable.

### Standby and timeouts

| Variable | Type | Default | Purpose |
| --- | --- | --- | --- |
| `RESILIENT_STORAGE_STANDBY_ENABLED` | bool | `true` | Attempt synchronous standby writes when eligible; `false` leaves replication pending for workers |
| `RESILIENT_STORAGE_STANDBY_TIMEOUT` | int, seconds | `5` | Request limit for package-managed S3 adapters, including probes |
| `RESILIENT_STORAGE_CONNECTION_TIMEOUT` | int, seconds | `5` | S3 connection limit, capped by the standby timeout |
| `RESILIENT_STORAGE_OPERATION_TIMEOUT` | int, seconds | `30` | Mutation time budget reserved under the lock |
| `RESILIENT_STORAGE_PROCESS_TIMEOUT` | int, seconds | `300` | rclone process deadline |
| `RESILIENT_STORAGE_PROCESS_IDLE_TIMEOUT` | int, seconds | `30` | rclone idle timeout |
| `RESILIENT_STORAGE_JOB_TIMEOUT` | int, seconds | `330` | Replication job timeout |
| `RESILIENT_STORAGE_HEALTH_JOB_TIMEOUT` | int, seconds | `1020` | Health job timeout |
| `RESILIENT_STORAGE_LEASE_SECONDS` | int, seconds | `390` | Processing lease; dispatch reservations last at least 60 seconds |
| `RESILIENT_STORAGE_PREPARING_GRACE_SECONDS` | int, seconds | `600` | Grace period before recovering abandoned preparations |

**Tune deadlines together.** Use positive timeouts. With the default rclone executor, the following must all hold (seconds):

| Constraint | With defaults |
| --- | --- |
| Twice standby ≤ operation | 10 ≤ 30 |
| Operation + standby < lock TTL | 35 < 420 |
| Process + lock wait + standby < both replication job and lock TTL | 310 < 330 and 310 < 420 |
| Process + lock wait < lease < lock TTL | 305 < 390 < 420 |
| Twice process < health job | 600 < 1020 |

For each role, keep `job timeout < worker timeout < Redis retry_after`. Package workers add 10 seconds to their job timeout (340 and 1030). The package-created connection uses the larger job timeout plus 180 seconds (1200). For an existing connection, [set its retry interval yourself](native-bootstrap.md#background-processing-without-application-queue-edits). A shared connection must cover both roles.

### Health and routing

| Variable | Type | Default | Purpose |
| --- | --- | --- | --- |
| `RESILIENT_STORAGE_FAILURE_THRESHOLD` | int, failures | `1` | Availability failures to open the circuit; an unavailable probe can suspend work immediately |
| `RESILIENT_STORAGE_THROTTLE_FAILURE_THRESHOLD` | int, failures | `3` | Threshold for throttling responses |
| `RESILIENT_STORAGE_RECOVERY_THRESHOLD` | int, probes | `5` | Consecutive successful capability probes required for recovery |
| `RESILIENT_STORAGE_CIRCUIT_COOLDOWN` | int, seconds | `60` | Circuit breaker cooldown after a qualifying failure |
| `RESILIENT_STORAGE_AUTOMATIC_FAILOVER` | bool | `false` | Allow eligible switches to fallback unless overridden on the disk |
| `RESILIENT_STORAGE_AUTOMATIC_FAILBACK` | bool | `false` | Allow verified return to preferred unless overridden on the disk |

Probe count alone is insufficient. The [recovery settings](configuration.md#recovery-after-a-backend-outage) for stability before replication (300 seconds), stability before failback (900 seconds), maximum probe gap (120 seconds) and catch-up concurrency (8) are **configuration keys only**. Both windows run from the first successful post-outage probe, not one after the other.

### Spool and retention

| Variable | Type | Default | Purpose |
| --- | --- | --- | --- |
| `RESILIENT_STORAGE_SPOOL_PATH` | string | `storage_path('app/resilient-storage/tmp')` | Writable temporary directory; rerun `resilient-storage:install` after changing it |
| `RESILIENT_STORAGE_MAX_OBJECT_SIZE` | int, bytes | `104857600` | Maximum object size (100 MiB) |
| `RESILIENT_STORAGE_COMPLETED_RETENTION_DAYS` | int, days | `30` | Minimum age for pruning completed operations |
| `RESILIENT_STORAGE_TOMBSTONE_RETENTION_DAYS` | int, days | `90` | Reserved setting; 1.0.0 does not prune tombstones by age |
| `RESILIENT_STORAGE_TEMP_FILE_HOURS` | int, hours | `24` | Minimum age for pruning temporary spool files |
| `RESILIENT_STORAGE_PRUNE_BATCH_SIZE` | int, operations | `500` | Completed-operation pruning batch size |

Pruning preserves the latest operation for each present object. It does not remove failed operations or object-state tombstones.
