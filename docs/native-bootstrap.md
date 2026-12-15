# Laravel-native bootstrap

## Goal and delivery scope

The application should configure its backend pair and choose a resilient disk, not copy package internals. Composer discovery registers the service provider. The provider owns schema discovery, queue defaults, worker budgets, and optional maintenance; package-owned S3 adapters supply safe request settings and the standard private-storage profile.

## Minimal private-S3 configuration

Configure two ordinary Laravel S3 disks with their credentials, bucket, region, and endpoint/path-style settings, or reuse existing ones. Add only this logical disk:

```php
'covers' => [
    'driver' => 'resilient',
    'name' => 'covers',
    'preferred' => 's3-primary',
    'fallback' => 's3-secondary',
],
```

After normal deployment migrations, use `Storage::disk('covers')` or select it for the desired Media Library collection. Keep routing unchanged until initialization, diagnostics, workers, existing-object onboarding, and application access checks pass.

The standard profile declares **private, bucket-policy-managed S3 storage**. It does not inspect, change, or prove bucket permissions: operators must provision and verify both private bucket policies. Public bucket policies and ACL-managed providers require explicit per-backend overrides; see [configuration](configuration.md).

The package builds separate S3 adapters for request coordination, health probes, and replication ACL checks. These force exceptions, disable SDK retries, and bound HTTP requests by the standby timeout, with connection timeouts capped at that bound. Original named disks, resolved instances, and configuration remain untouched. Endpoint, credentials/provider chain, bucket, root, and unrelated HTTP options are retained.

For policy-managed adapters, application disk defaults for `visibility`, `directory_visibility`, and per-object `ACL` are not inherited. These cannot change the declared bucket policy. Per-operation visibility must match the declaration. Explicit ACL-managed profiles retain their object-ACL capability requirement and adapter options. Non-S3 adapters retain their explicit custom-executor and deadline contract.

## No generated application scaffolding

After installing this version through Composer:

```bash
php artisan resilient-storage:install
php artisan migrate
```

`install` only prepares the configured local spool (0750 subject to umask) and prints prerequisites. It does not publish files, run migrations, write credentials, contact backends, initialize durable state, or change media routing. Set web/worker ownership appropriately. Laravel loads package migrations from the installed package during its ordinary migration command.

Defaults load from the package; publishing `config/resilient-storage.php` is optional. Applications can override specific settings in their service provider using Laravel's configuration repository. The `resilient-storage-config` and `resilient-storage-migrations` publication tags remain available for advanced/customized installations.

Physical disks and a logical disk belong in `config/filesystems.php`, or may be configured by an application service provider. The [backend example](../examples/filesystems.php) contains ordinary S3 connections, without copied retry/deadline settings. No per-backend visibility configuration is needed for the standard private-S3 profile.

## Background processing without application queue edits

The provider registers `queue.connections.resilient-storage` only if the application has not defined it. It uses Laravel's `database.redis.default` connection, the Redis queue driver, and a retry interval derived from both storage job budgets (1,200 seconds with defaults). It leaves `queue.default` and all existing queue connections unchanged.

The default replication connection is `resilient-storage`; health jobs inherit it unless explicitly overridden. A published configuration or environment override remains authoritative. Redis infrastructure and a supported Redis client must already be available; nothing is provisioned automatically.

Supervise these ordinary Laravel workers:

```bash
php artisan resilient-storage:work
php artisan resilient-storage:work --role=health
```

The commands delegate to Laravel's `queue:work`, selecting the configured storage queue, attempts, and job timeout plus ten seconds. Defaults are 340 seconds for replication and 1,030 seconds for health. They refuse non-Redis connections or retry intervals at/below the worker timeout. `--once` and `--stop-when-empty` support controlled runs. The process manager must allow the longest running job to finish during shutdown.

Use a reviewed graceful refresh after caching configuration. A process-group
SIGTERM can interrupt rclone immediately regardless of the shutdown wait; see
[worker shutdown and retry behavior](operations.md#refreshing-workers-without-interrupting-rclone).

The package does not require or modify Horizon. Existing Horizon deployments may retain equivalent manually configured supervisors instead of starting duplicate workers.

Install rclone 1.70.0+ on each replication and health worker for the default executor.

## Maintenance without application schedule edits

Explicitly opt in after configuring shared scheduler cache and package state:

```dotenv
RESILIENT_STORAGE_MAINTENANCE_ENABLED=true
```

The provider registers monitor/sweep every minute, completed-operation pruning daily, and temporary-file pruning hourly. Each event uses Laravel's overlap and single-server mutexes. The application still runs Laravel's normal scheduler every minute, with a shared default cache across scheduler nodes. This switch registers events; it does not execute them during application boot.

Rebuild configuration cache and restart long-lived workers/schedulers after changes. Initialization, backend probes, existing-object onboarding, URL delivery, readiness verification, and automatic-switch activation remain explicit; see [installation](installation.md). Automatic failover/failback remain false by default.

## Deployment and rollback

See the [upgrade checklist](upgrades.md#upgrade-checklist) before changing an existing installation.

- Review automatic migration discovery before the next normal deployment migration. It makes pending package migrations visible without publishing, but never executes them during provider boot.
- Existing canonical published migration filenames share Laravel's migration history with package-owned files. Applied names are not rerun. Keep canonical filenames stable; renamed/modified copies require an application-specific review.
- Publication remains supported. Do not delete existing published files automatically: they may contain application-owned work. Custom table names/connections must be configured before first migration and stay stable afterward.
- Coordinate queue changes with draining/restarting old workers. Existing explicit queue settings are preserved, including those in previously published config. To adopt package defaults, remove obsolete overrides after reviewing pending jobs.
- Remove old manually registered maintenance events **before** opting into provider-managed maintenance; otherwise both sets run.
- To roll back maintenance registration, disable the opt-in, rebuild config, and restart schedulers. Reverting package code does not drop schema or delete objects. Review queued payloads and pending work before any version rollback.

## Acceptance evidence

Tests exercise ordinary migrations without publication, repeated canonical publication/migration/rollback, existing connection/table overrides, cached configuration, scheduler resolution, worker delegation, unsafe retry rejection, and unchanged business queue settings. Blank-application installation checks assert that no package configuration or migration files were copied into the application.

The S3 installation acceptance path adds only the disk definitions to a blank application, uses package queue/maintenance defaults, and runs with cached configuration. It exercises write/read, stream reads, metadata, replacement, asynchronous replication/deletion, health jobs, and readiness verification. Separate source/target endpoints are supported for independent disposable backends. No real provider, production readiness, public URL serving, or automatic-switch guarantee follows from these local checks.

For application tests that do not exercise replication, fake the selected logical disk with Laravel's `Storage::fake('covers')`. Faking only a named physical S3 disk does not replace the package's independently built adapters. Package integration tests should use disposable backends or the filesystem-manager/container seam deliberately.
