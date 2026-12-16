# Resilient Storage for Laravel

[![Packagist](https://img.shields.io/packagist/v/ephort/resilient-storage.svg)](https://packagist.org/packages/ephort/resilient-storage)
[![Tests](https://github.com/ephort/resilient-storage/actions/workflows/tests.yml/badge.svg)](https://github.com/ephort/resilient-storage/actions/workflows/tests.yml)

Use one Laravel filesystem disk backed by two storage providers. Resilient Storage tracks the active backend, records replication work in MySQL, and verifies recovery before automatic failback.

## Keep your existing storage calls

Reuse your disk name so ordinary reads, writes and deletes can keep the same syntax. Run writes and deletes outside transactions on the package database connection.

```php
Storage::disk('my-disk')->put('photo.jpg', $contents);
$photo = Storage::disk('my-disk')->get('photo.jpg');
Storage::disk('my-disk')->delete('photo.jpg');
```

For an **empty, writable S3 disk**, move its settings to `my-disk-primary` in `config/filesystems.php`, add a second independent disk, and give the resilient disk the original name. Physical disks cannot use Laravel's `prefix` or `read-only` wrappers.

**Before**

```php
'my-disk' => [
    'driver' => 's3',
    // Existing S3 settings
],
```

**After**

```php
'my-disk-primary' => [
    'driver' => 's3',
    // The same S3 settings
],
'my-disk-fallback' => [
    'driver' => 's3',
    // Independent fallback bucket and credentials
],
'my-disk' => [
    'driver' => 'resilient',
    'name' => 'my-disk',
    'preferred' => 'my-disk-primary',
    'fallback' => 'my-disk-fallback',
],
```

**Before switching traffic**, follow the [installation guide](docs/installation.md) to set up migrations, workers and maintenance. For a populated disk, [migrate existing files](docs/installation.md#existing-files) instead of renaming it in place. Check provider-specific features such as S3 temporary URLs separately.

## Architecture

```mermaid
flowchart LR
    App[Laravel application] --> Disk[Resilient disk]
    Disk -->|Active or standby| P[Preferred storage]
    Disk -->|Active or standby| F[Fallback storage]
    Disk <--> DB[(MySQL: disk state and replication outbox)]
    Disk --> Q[Redis queues]
    Scheduler[Laravel scheduler] --> Q
    Q --> W[Replication and health workers]
    W <--> DB
    W -->|Replicate and verify| P
    W -->|Replicate and verify| F
```

## What you get by default

For two private S3 buckets, start with the package defaults. You supply the disks and shared infrastructure, initialize the disk and run the workers. You can leave most [environment variables](docs/environment.md) unset.

| Area | Default behavior |
| --- | --- |
| Access | Assumes private buckets managed by bucket policy. You must configure and verify the policies. |
| Writes | Attempts a standby write when eligible. Each package-managed S3 request has a 5-second timeout. A successful write can still leave replication pending. |
| Object size | Limits each object to 100 MiB. Check this against your application's upload limit. |
| Background work | Uses separate Redis queues for replication and health. Replication allows 5 chargeable attempts; a confirmed provider outage does not spend them. |
| Recovery | Replication resumes after at least 5 consecutive successful probes and 5 minutes of stability. Automatic failback, if enabled, requires at least 15 minutes from the first successful probe, catch-up and verification. |

**Scheduled maintenance, automatic failover and automatic failback are off by default.** [Enable maintenance](docs/environment.md#enable-maintenance) for monitoring, retries and cleanup. You can run it without allowing automatic traffic switches.

## Requirements

| Laravel | PHP |
| --- | --- |
| 13 | 8.4 |
| 12 | 8.3, 8.4 |
| 11.48+ (legacy) | 8.3 |

The standard S3 setup uses MySQL/InnoDB with `pdo_mysql`, Redis with a Laravel-compatible client, a shared cache that supports atomic locks, and rclone 1.70.0+ on replication and health workers. See [compatibility](docs/compatibility.md).

## Install and try an empty disk

Start with two independent, empty S3 buckets. Verify that both bucket policies enforce private access. Keep your application's default disk unchanged.

```bash
composer require ephort/resilient-storage:^1.0 league/flysystem-aws-s3-v3:^3.25
```

Laravel discovers the provider and migrations automatically. The optional [bootstrap command](docs/native-bootstrap.md) prepares the local spool directory and prints setup guidance. Ensure the application and workers can write to the spool on each host.

```bash
php artisan resilient-storage:install
```

Add the following entry to `disks` in `config/filesystems.php`, using the names of your [two configured S3 disks](examples/filesystems.php):

```php
'documents' => [
    'driver' => 'resilient',
    'name' => 'documents',
    'preferred' => 'documents-primary',
    'fallback' => 'documents-fallback',
],
```

After confirming that all application and worker processes share the same Redis cache and key namespace, set:

```dotenv
RESILIENT_STORAGE_LOCK_STORE=redis
RESILIENT_STORAGE_LOCK_STORE_SHARED=true
```

See [Environment variables](docs/environment.md) for copyable minimal and production examples, defaults, timeout constraints and per-disk activation.

Refresh cached configuration if applicable. Review pending migrations, initialize the disk, and check local prerequisites:

```bash
php artisan migrate
php artisan resilient-storage:initialize --disk=documents
php artisan resilient-storage:diagnose --no-probe
```

Run the two workers as separate supervised processes:

```bash
php artisan resilient-storage:work
php artisan resilient-storage:work --role=health
```

For scheduled monitoring, retries, and cleanup, review shared scheduler locks, set `RESILIENT_STORAGE_MAINTENANCE_ENABLED=true`, and run Laravel's scheduler every minute. Refresh cached configuration and restart long-lived processes after changes.

## Verify the setup

Run `php artisan resilient-storage:diagnose` to create, read, and delete temporary probe objects on both backends. Then try a disposable file through Laravel:

```php
use Illuminate\Support\Facades\Storage;

$disk = Storage::disk('documents');
$disk->put('checks/hello.txt', 'Hello');
$contents = $disk->get('checks/hello.txt'); // Hello
```

Once replication drains, run `php artisan resilient-storage:verify documents` to check the active backend against the standby. Delete the test file through the logical disk and confirm the deletion replicates.

**Existing files:** Initialization creates disk state, not object history. On 1.1 development builds, start with `php artisan resilient-storage:adopt documents --dry-run`. [In-place adoption](docs/adoption.md) requires a write freeze and explicit permission to replace primary metadata. For 1.0.x, follow the [application migration guide](docs/installation.md#migrating-through-the-application). Review [operations and recovery](docs/operations.md) before enabling automatic switching.

## Project resources

[Documentation](docs/) · [Configuration](docs/configuration.md) · [Contributing](CONTRIBUTING.md) · [Security policy](SECURITY.md) · [MIT license](LICENSE.md)
