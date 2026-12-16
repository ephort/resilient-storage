# Installation: Two S3 Backends

The application supplies its backend pair and selects a logical disk; the package owns the Laravel wiring. Keep existing application routing unchanged until the disk is verified. Automatic failover and failback remain disabled by default.

## 1. Prerequisites and Composer

Use a [supported Laravel/PHP combination](compatibility.md), MySQL/InnoDB, Redis with a supported Laravel client, a shared lock-capable cache, and rclone 1.70.0+ on each replication/health worker. Provision two independent private buckets and credentials with the permissions described in [security.md](security.md).

Never commit tokens, `auth.json`, or private keys.

```bash
composer require ephort/resilient-storage:^1.0 league/flysystem-aws-s3-v3:^3.25
php artisan resilient-storage:install
```

Composer discovery registers the provider. `install` prepares the configured spool directory with mode `0750` (subject to umask); it does not copy package files, run migrations, contact backends, initialize state, change routing, or enable failover. Give both web processes and workers writable ownership. Rerun it after changing the spool path.

## 2. Configure the backend pair

Start with the [minimal or production `.env` example](environment.md). The package reads `RESILIENT_STORAGE_*` settings; your application's filesystem configuration chooses the S3 variable names.

Reuse two ordinary Laravel S3 connections, or add the entries from [examples/filesystems.php](../examples/filesystems.php) under your application's `disks` array. Do not replace default disks or local imports/exports/conversion scratch storage.

With existing `s3-primary` and `s3-secondary` connections, add:

```php
'documents' => [
    'driver' => 'resilient',
    'name' => 'documents',
    'preferred' => 's3-primary',
    'fallback' => 's3-secondary',
],
```

The logical `name` must match the configuration key. Physical S3 connections supply the usual credentials/provider chain, region, bucket, and optional endpoint/path-style settings. Keep secrets in the environment.

Use writable physical disks without Laravel's `prefix` or `read-only` wrappers. The package rejects these settings because direct adapter access and rclone cannot enforce them. Do not remove a tenant prefix or a write restriction to make an existing disk pass validation. Provision separate storage instead.

No copied timeout/retry/visibility blocks are needed for the standard profile. The package builds isolated adapters with bounded requests and SDK retries disabled; the original named disks remain unchanged.

**Standard profile:** private, bucket-policy-managed storage without object ACL operations. This is a deployment declaration, not automatic policy detection. Verify actual bucket privacy and capabilities. Public/ACL-managed providers need explicit compatible overrides; see [configuration](configuration.md).

## 3. Prepare Laravel infrastructure and state

Use the application's normal MySQL and Redis configuration. The package uses the default database unless `RESILIENT_STORAGE_DB_CONNECTION` names another connection.

For a verified shared Redis lock store:

```dotenv
RESILIENT_STORAGE_LOCK_STORE=redis
RESILIENT_STORAGE_LOCK_STORE_SHARED=true
```

The shared-store flag is an operator assertion: verify that all web/worker processes share the same cache service and key namespace before setting it. Multiple scheduler nodes also need a shared default scheduler cache.

Review table names/connections before the first migration, then use your normal deployment migration pipeline:

```bash
php artisan migrate
php artisan config:cache
php artisan resilient-storage:initialize --disk=documents
php artisan resilient-storage:diagnose --no-probe
```

Package migrations are discovered automatically; no publication is required. Existing canonical applied migration names are not rerun. Never use `migrate:fresh` on application data.

`initialize` creates durable disk state, not historical object generations or media records. `--no-probe` skips backend capability probes, not schema, configuration, initialized state, spool, or local rclone checks.

## 4. Run package workers and maintenance

Supervise:

```bash
php artisan resilient-storage:work
php artisan resilient-storage:work --role=health
```

The provider supplies an isolated Redis queue connection. Worker commands select the appropriate queue, attempts, and timeout, and validate the retry interval. No application queue or Horizon edits are required for this standard path. Allow the longest running job to finish during process-manager shutdown.

Enable provider-managed maintenance after reviewing scheduler locks and removing any duplicate manual events:

```dotenv
RESILIENT_STORAGE_MAINTENANCE_ENABLED=true
```

Rebuild config cache and restart long-lived workers/schedulers after configuration changes. Laravel's normal scheduler must run every minute. The provider registers monitor/sweep every minute, completed-work pruning daily, and spool pruning hourly; it does not start the scheduler or enable automatic switching. See [native bootstrap](native-bootstrap.md) for defaults, overrides, and optional application-managed/Horizon arrangements.

## 5. Verify application behavior before activation

Run live diagnostics explicitly:

```bash
php artisan resilient-storage:diagnose
```

This creates/reads/deletes temporary health-probe objects on both backends. A diagnostics pass does not prove that workers/schedulers are alive, public URLs work, or the fallback is ready.

For new/empty buckets, exercise upload, read, replacement, streams, deletion, and asynchronous replication through `Storage::disk('documents')` using disposable keys. Confirm both workers run, pending operations drain, and maintenance executes. Then run full verification:

```bash
php artisan resilient-storage:verify documents
```

Only select the disk for the intended application collection after these checks. Public URLs require a stable application/CDN origin serving through the logical storage decision; the package does not provision an origin, make a provider URL fail over, or offer provider-specific temporary signing. Private downloads require an authorized application endpoint.

Automatic failover/failback activation is a separate reviewed step requiring readiness, staging outage/recovery checks, and operational monitoring. Check [per-disk overrides before activation](environment.md#activate-automatic-switching) and review [operations](operations.md).

## Database transactions

Writes and deletes inside a transaction on the package's database connection throw `StorageMutationInsideTransactionException`. Move them outside the transaction or register an after-commit callback on that connection. For example, when both use Laravel's default connection:

```php
DB::transaction(function () use ($contents) {
    // Save the application's database changes here.
    DB::afterCommit(function () use ($contents) {
        if (! Storage::disk('documents')->put('photo.jpg', $contents)) {
            throw new RuntimeException('Photo upload failed.');
        }
    });
});
```

The callback runs only after the outer transaction commits. A storage failure cannot roll back that commit. Handle exceptions and arrange retries in the application if delivery is required.

## Existing files

For a populated preferred bucket, see [Adopting existing S3 files (1.1 development)](adoption.md) before changing routing. In-place adoption requires a write freeze and rewrites primary object metadata. Neither `initialize` nor `verify` creates the object history needed for deferred deletes.

### Migrating through the application

Keep existing files on their original disk and use a new resilient disk for future uploads, or migrate through the application:

1. Prepare and test a new logical disk with two empty private buckets. Keep the original disk available and automatic switching off.
2. Pause writes and deletes during the migration. Inventory the original keys, checksums, visibility and required metadata.
3. Read each original and write it through the **logical disk** using the same key and compatible visibility and metadata. Check each write for failure. This creates the database history and object identity metadata; copying directly between buckets does not.
4. Wait for replication to drain, investigate any failed operations, and run `php artisan resilient-storage:verify documents` using your new disk name. Compare the migrated inventory and checksums with the original and test application access.
5. Only then change routing or stored disk references and resume writes. Keep the originals until you have verified the cutover. Reconcile any subsequent writes and deletes before rolling back.
