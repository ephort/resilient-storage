# Migrations and Upgrades

## Migration discovery

For a new installation of v1.0.0, follow the [installation guide](installation.md).

Laravel discovers package migrations directly. Use the normal deployment migration command without publication:

```bash
php artisan migrate
```

Automatic discovery makes any unapplied package migrations visible to the next deployment migration. Review pending migrations before deploying. Existing canonical applied names are not rerun.

Published migrations remain supported and must retain canonical filenames. Never edit released migrations. Do not automatically delete published files: they may contain application-owned changes. Renamed or modified copies need an application-specific review.

Table names and the database connection may be configured before initial installation. Changing either later requires an application-owned migration and a coordinated configuration deployment.

## From 1.0.x to 1.1 (development)

Run the upgrade checklist even if you have no historical objects. Migration `000008` adds adoption runs, temporary work items, operation ownership and disk verification state. It does not scan buckets or change application routing. Existing installations need no new environment settings, workers or schedules.

Before [starting adoption](adoption.md), confirm that every writer and worker runs the upgraded code. Do not downgrade during a run, including while paused or blocked. Rolling back a migration cannot reverse remote metadata changes. After adoption, keep the schema and managed history: automatic failback depends on them.

## Upgrade checklist

1. Drain/stop package workers and pause package schedules using the deployment's normal process management.
2. Back up the durable state tables.
3. Install the target version of `ephort/resilient-storage` through Composer, review pending migrations, and run the normal migration pipeline. `resilient-storage:install` only prepares the spool; it does not publish resources.
4. Review existing configuration. Explicit queue connections, visibility profiles, and other published values remain authoritative. Adopt defaults only after reviewing queued work; remove obsolete overrides rather than blindly replacing/deleting the file.
5. If adopting package-managed maintenance, remove the old manual events before setting `RESILIENT_STORAGE_MAINTENANCE_ENABLED=true`. Otherwise leave it false and retain existing schedules.
6. Configure supervision for `resilient-storage:work` and `resilient-storage:work --role=health`, or retain equivalent existing workers/Horizon supervisors with safe retry/timeout settings. Do not run duplicate worker arrangements unintentionally.
7. Rebuild cached configuration, prepare spool permissions, and run diagnostics. Full diagnostics write temporary probes to both backends; `--no-probe` skips only those backend probes.
8. Restart workers/schedulers and validate application operations, replication, access/URLs, and readiness. Keep automatic switching disabled unless separately approved.

The default package queue connection is the isolated `resilient-storage` Redis connection, using Laravel's default Redis server configuration. The package leaves business connections and `queue.default` unchanged.

S3 request coordination, health probes, and replication ACL checks use package-owned adapters with bounded deadlines and SDK retries disabled. Named S3 disk instances/configurations remain unchanged. The default S3 profile declares private bucket-policy-managed storage; it does not prove bucket privacy. Explicit public/ACL profiles are supported. Policy-managed adapters do not inherit per-object ACL/visibility defaults from application disks.

Faking only a physical S3 disk does not intercept package-created adapters. Application tests that do not exercise replication should fake the logical disk, for example `Storage::fake('documents')`.

## Rollback

Disable package-managed maintenance, rebuild config, and restart scheduler processes before restoring manual events. Review durable state and drain queued work before any package downgrade. Restore the matching S3, queue, worker, and scheduler configuration. A Composer downgrade alone is not a complete rollback.

There is no automatic uninstall migration because deleting durable state can make existing replicas ambiguous.
