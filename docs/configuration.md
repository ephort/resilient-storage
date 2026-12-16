# Configuration Reference

For first-time bootstrap, use the [installation guide](installation.md). See [Environment variables](environment.md) for `.env` examples, defaults, units, timeout constraints and activation. This page covers disk configuration and recovery settings.

The [native bootstrap](native-bootstrap.md) makes configuration/migration publication optional and supplies the `resilient-storage` Redis queue connection by default. Maintenance is opt-in via `maintenance.enabled` (`RESILIENT_STORAGE_MAINTENANCE_ENABLED`, default false). Explicitly configured connections and published configuration remain authoritative.

Define each logical disk in `config/filesystems.php`, or use Laravel's configuration repository in an application service provider. A logical disk has exactly two distinct physical disks and a stable `name` matching its configuration key.

For [existing storage adoption](adoption.md#authorize-conditional-writes), `resilient-storage.adoption.backends` defaults to an empty array. Only declare capabilities for the named physical backends after testing their conditional writes. Leave this setting empty for normal operation.

Install Laravel's Flysystem S3 adapter before configuring S3-backed physical disks:

```bash
composer require league/flysystem-aws-s3-v3:^3.25
```

```php
'documents-primary' => [
    'driver' => 's3',
    'bucket' => env('PRIMARY_S3_BUCKET'),
    'endpoint' => env('PRIMARY_S3_ENDPOINT'),
    'key' => env('PRIMARY_S3_KEY'),
    'secret' => env('PRIMARY_S3_SECRET'),
    'region' => 'us-east-1',
],

'documents-fallback' => [
    'driver' => 's3',
    'bucket' => env('FALLBACK_S3_BUCKET'),
    'endpoint' => env('FALLBACK_S3_ENDPOINT'),
    'key' => env('FALLBACK_S3_KEY'),
    'secret' => env('FALLBACK_S3_SECRET'),
    'region' => 'us-east-1',
    'use_path_style_endpoint' => true,
],

'documents' => [
    'driver' => 'resilient',
    'name' => 'documents',
    'preferred' => 'documents-primary',
    'fallback' => 'documents-fallback',
    'url' => env('DOCUMENTS_PUBLIC_URL'),
    'automatic_failover' => false,
    'automatic_failback' => false,
],
```

The package creates its own S3 adapters with exceptions enabled, SDK retries disabled, HTTP timeout equal to `RESILIENT_STORAGE_STANDBY_TIMEOUT`, and connect timeout capped at that value. It does not mutate the named disks, even when they have other timeout/retry/visibility settings for unrelated callers. Other HTTP options are preserved. The default replication executor requires rclone 1.70.0 or newer. Custom network adapters require explicit enforced deadlines and a custom replication executor.

Set `RESILIENT_STORAGE_LOCK_STORE` to a database, DynamoDB, Memcached, or Redis cache store shared by every application process. Set `RESILIENT_STORAGE_LOCK_STORE_SHARED=true` only after verifying that topology. Database lock stores must use a shared MySQL connection; process-local and custom cache drivers do not pass diagnostics.

The default for S3 is private, bucket-policy-managed visibility with no object ACL operations. This is a deployment declaration, not automatic detection of actual permissions. Verify both bucket policies before use. No configuration block is needed for this standard profile.

To override a backend, set `resilient-storage.visibility.backends.<disk>` through Laravel's configuration repository in your service provider, or publish the optional configuration file. Existing explicit declarations remain authoritative; malformed overrides are rejected, not replaced by defaults. For example, the equivalent explicit private profile is:

```php
'visibility' => [
    'backends' => [
        'documents-primary' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'private',
        ],
        'documents-fallback' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'private',
        ],
    ],
],
```

Use `acl-managed` only when object ACL operations are supported and set `object_acl_supported` to `true`. For bucket-policy-managed storage, set `object_acl_supported` to `false` and declare the fixed `private` or `public` visibility. Both backends in a resilient pair must use compatible fixed visibility.

On ACL-managed disks, `setVisibility($path, 'private')` requires both backends to acknowledge the change. If replication is deferred, the operation reports failure and retains pending repair. A public replica may remain accessible until repaired. Use private buckets and application-controlled delivery when access must be revoked immediately during outages.

The main settings groups are:

- `database`: connection and durable table names.
- `locks`: supported shared lock store, explicit shared-store declaration, wait time, and TTL.
- `queue`: replication and health queue connections, names, attempts, and sweep batch size.
- `standby`: bounded synchronous standby writes.
- `timeouts`: request, process, job, health-job, lease, and abandoned-preparation bounds.
- `health`: failure, throttling, recovery, and circuit-breaker thresholds.
- `spool`: temporary directory and maximum object size.
- `retention`: operation, tombstone, and temporary-file retention.
- `executor` and `health.probe`: optional replacement classes.

Run `php artisan config:cache` after deployment configuration is complete.

## Recovery after a backend outage

The existing monitor and sweep run once per minute when package maintenance is enabled. Keep the Laravel scheduler and both health and replication workers running with shared locks. Recovery uses the existing queues and disk mappings. No additional scheduler entry, published configuration or environment variable is required.

| `resilient-storage.health` key | Default | Meaning |
| --- | ---: | --- |
| `recovery_threshold` | 5 | Consecutive successful capability probes required to resume replication |
| `minimum_stable_seconds` | 300 | Minimum uninterrupted stability before resuming replication |
| `failback_stable_seconds` | 900 | Additional minimum stability requirement for automatic failback, if enabled |
| `max_probe_gap_seconds` | 120 | Largest interval between probes that preserves the success streak |
| `catch_up_concurrency` | 8 | Maximum simultaneous catch-up transfers across workers for a recovering backend |

Use positive integers up to 2,147,483,647 for counts and seconds, and 1–8 for concurrency. Set only the keys you want to override. Explicit settings, including `RESILIENT_STORAGE_RECOVERY_THRESHOLD`, take precedence over defaults. Rebuild cached configuration after changes and restart long-lived workers.

Both stability windows start at the first successful post-outage capability probe. A failure or excessive gap resets the evidence. With minute-by-minute successes starting at 10:00, the fifth success at 10:04 meets the count; replication can resume at 10:05. Catch-up starts at one transfer and ramps through 2, 4 and 8 as successful batches and fresh probes allow, subject to the ceiling and available workers. One worker can drain the backlog.

Replication resumes independently of automatic routing. Automatic failback remains opt-in and cannot occur before 10:15 in this example. It also requires a drained current backlog, full verification and final atomic cutover checks.

Use `php artisan resilient-storage:diagnose --no-probe` to inspect the effective settings, pending count and oldest pending age, role suspension, probe streaks and catch-up limits without touching backend objects. Stale monitoring means there is no recent probe evidence; check scheduler activity and health queue processing. Alert on prolonged suspension, growing pending counts and increasing oldest pending age. If probes are current and no role is suspended, check the sweep, replication workers and object backoff. A live diagnostic probe does not advance recovery.
