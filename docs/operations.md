# Operations and Failure Semantics

For a complete first-time setup with a dedicated Redis connection and matching worker/Horizon examples, follow [installation.md](installation.md).

A successful mutation means the intended generation reached at least one healthy backend and its durable operation state was committed. It does not promise both backends completed synchronously. Pending replication remains recoverable from MySQL even if a Redis job is deleted.

Reads use the durable active backend. Genuine object absence does not trigger failover. Availability failures may trigger failover only when automatic failover is enabled, fallback readiness was established by full verification, and no unsafe backlog exists. Authentication, configuration, and capacity failures fail closed.

Failback is sticky: preferred health must recover, replication backlog must drain, full one-way verification must pass, and the final state transition must succeed atomically.

On [adopted disks](adoption.md), automatic failback compares both inventories and streams the contents of both copies against current managed history. The replication queue advances up to 32 pairs per job with a soft 64 MiB limit per side; a single larger object may proceed. A sweep can resume a lost delivery. `resilient-storage:diagnose --no-probe` reports checkpoint counts. A write invalidates progress, so busy applications may need a quiet window for cutover. Manual `verify` still uses the configured executor.

## Workers

Run `php artisan resilient-storage:work` for replication and `php artisan resilient-storage:work --role=health` for health checks. These commands configure queue and worker timeouts without application queue edits. See [native bootstrap](native-bootstrap.md) for overrides.

Run replication and health workers for the configured queue names. Configure each queue so the package job timeout is less than the worker timeout, which is less than Redis `retry_after`. With the default package timeouts, set the shared worker timeout above 1020 seconds and `retry_after` above that worker timeout, or use separate replication and health connections with worker timeouts above 330 and 1020 seconds respectively and a larger `retry_after` for each connection. The lease must outlive process execution, and the lock TTL must outlive the lease.

### Refreshing workers without interrupting rclone

The package worker is an ordinary Laravel queue worker; rclone is its child
process. Prefer a graceful worker exit after the current job, followed by the
process manager's automatic restart. Laravel's `queue:restart` requests that
behavior, but its cache restart signal is shared by workers using that application's
restart cache namespace: it is **not** limited to the storage queues. Review the
affected workers and cache scope before using it. Do not clear shared cache or
restart unrelated services.

For a Supervisor-managed storage worker with PHP's `pcntl` support, parent-only
SIGTERM lets Laravel finish the current job before exiting. Review these settings
for the specific storage processes, not the whole server:

```ini
stopsignal=TERM
stopasgroup=false
killasgroup=true
stopwaitsecs=1200
```

The wait must exceed the longest configured worker timeout; 1200 seconds
accommodates the package's default 340/1030-second workers, not arbitrary
overrides. `stopasgroup=true` sends the **initial** SIGTERM to rclone too, even
with a long `stopwaitsecs`. `killasgroup=true` still permits eventual cleanup if
the grace period expires. Verify the process manager actually supervises the PHP
worker rather than a shell wrapper.

After saving/caching configuration, request the reviewed graceful refresh and
confirm each replacement started after the cache update. Inspect current
replication state before and after the refresh; do not assume a process-manager
Restart button drains child processes. If restoring connectivity would otherwise
require restarting an active copy, let the old job drain or use the reviewed
parent-only shutdown rather than a process-group stop.

Signal-interrupted rclone execution is retryable within the configured attempt
budget. The durable operation keeps its UUID and generation; eligible pending
work and expired processing leases can be redispatched by the maintenance sweep.
Retries recheck source checksum and final target identity, including when a
signal arrived after a target write. Newer generations and tombstones remain
fenced by the outbox. Repeated interruptions can still exhaust the budget.
Authentication and configuration errors remain permanent. The sweep does not
revive operations already marked `failed`; inspect those separately before recovery.

## Deployments and rollback

1. Before schema changes, pause mutations and scheduled package work, gracefully drain workers and back up the package tables. Do not mix worker versions.
2. Deploy the package, apply [migrations](upgrades.md) on the configured connection and rebuild cached configuration. Preserve queued jobs.
3. Resume health and replication workers and the minute scheduler. Check `php artisan resilient-storage:diagnose --no-probe` and observe monitor and sweep activity before resuming mutations.

Prefer a forward fix. Before rollback, pause mutations and maintenance, drain workers and preserve the current state with a matching database backup. Reversing migrations can discard suspension, probe, reservation and retry data. Reconcile outstanding work and provider health before resuming. Never start workers that cannot honor an existing suspension.

## Retry budgets and queue capacity

`attempts` counts claims. `execution_failures` counts chargeable failures, independent of Laravel deliveries. A stale delivery, lost worker, lock contention or confirmed provider outage does not spend the retry budget. A lost dispatch becomes eligible after `dispatch_until` (the lease duration, at least 60 seconds); a crashed transfer must also lose its processing lease. The sweep can recover both without clearing the queue. Exhausting queue delivery attempts raises `StorageMaintenanceFailed`; permanent object failure raises `StorageReplicationPermanentlyFailed`.

With Laravel's Redis queue, new replication deliveries pause when the queue reaches `resilient-storage.queue.sweep_batch_size` (including ready, delayed and reserved jobs). Use a dedicated queue so unrelated jobs do not consume this capacity. Pending work stays in MySQL for a later sweep.

Keep capacity available on the authoritative provider for the entire outage plus catch-up.

## Watching recovery

An outage leaves current obligations pending. The affected role blocks dependent transfers, including standby writes. If a failed transfer proves a transport outage but cannot identify which end, both roles wait for independent probes. Deletes normally require only their target. Ordinary application reads and manual diagnostics do not count as capability probes.

With [default settings](configuration.md#recovery-after-a-backend-outage), six successful minute probes span the required five minutes. The sweep then admits work at 1, 2, 4 and up to 8 simultaneous transfers per recovering role and logical disk. Each increase requires a completed batch and a later successful probe. One worker can drain the backlog. A fresh outage closes the gate and resets the ramp. Automatic failback additionally requires 15 minutes from the first uninterrupted success, a drained backlog, full verification and final fenced checks. A mutation during verification requires another verification.

Route the sweep's `Resilient storage replication delayed` warnings to monitoring. They report disk, pending count, oldest pending timestamp and reasons: stale probes, increasing backlog, prolonged suspension or old work. The last two use the failback interval even when switching is disabled. Monitor scheduler heartbeat independently: a stopped scheduler cannot emit alerts. Investigate permanently failed current generations and credential, capacity or integrity errors separately; successful probes never repair failed rows.

## Scheduler

Set `RESILIENT_STORAGE_MAINTENANCE_ENABLED=true` to register monitor, sweep, prune, and prune-temp through the provider. Do not also register them manually. Full diagnostics remain an explicit operator action and are not included in provider maintenance.

For application-managed schedules, disable provider maintenance and register:

```php
use Illuminate\Support\Facades\Schedule;

Schedule::command('resilient-storage:monitor')->everyMinute()->onOneServer()->withoutOverlapping();
Schedule::command('resilient-storage:sweep')->everyMinute()->onOneServer()->withoutOverlapping();
Schedule::command('resilient-storage:prune')->daily()->onOneServer()->withoutOverlapping();
Schedule::command('resilient-storage:prune-temp')->hourly()->onOneServer()->withoutOverlapping();
```

Every scheduler node must use the same lock-capable cache store so `onOneServer` and `withoutOverlapping` coordinate across the deployment.

Use `resilient-storage:verify {disk}` for full readiness verification. `--prefix` is diagnostic only and never marks a fallback globally ready.

All commands return a non-zero exit status when requested work or validation fails. Alert on permanent replication, authentication, verification, and maintenance-failure events described in [extensions.md](extensions.md).
