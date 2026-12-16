# Storage recovery acceptance

Run from the package root on a development machine with local Docker Engine
or OrbStack, Compose v2 (`--wait`), Python 3, AWS CLI v2, PHP 8.4 with
`pdo_mysql`, `redis`, `pcntl` and `curl`, Composer 2, Node 24 and rclone (CI uses 1.70.3).

**Use a local Docker context.** The runner deliberately interrupts storage
connections and deletes test data. Let it provision its own disposable services.

```sh
bash tests/Resilience/run.sh
bash tests/Resilience/run.sh --adoption
bash tests/Resilience/run.sh --extended
bash tests/Resilience/run.sh --scale
```

The runner installs a disposable Laravel 13 application with this checkout
as a Composer path dependency. Node uses only built-in modules to drive PHP
CLI processes and Toxiproxy. No browser, web server, cloud account, application `.env` or
shared database is needed. Docker starts MySQL, Redis and two independent
VersityGW instances. The app and rclone reach each gateway through its own
Toxiproxy listener. Published ports are dynamic and loopback-only. Each run
owns its credentials, buckets, project, network and anonymous volumes. The
runner removes that project and temporary app even on test failure.

The runner writes random bytes through Laravel's logical disk, reads them
during a primary outage and replaces them. It checks the current UUID, generation,
physical SHA-256 digests, retry accounting, queue sizes and verification
epoch. A failed probe interrupts recovery. Five rapid successes alone cannot
release work; at 300 seconds replication resumes, and at 900 seconds a full
verification permits failback. The reverse outage checks that the primary
continues serving writes, then a logical delete must remove both copies.
The extended run adds a one-direction network stall and superseding writes.

`--adoption` seeds 65 historical objects (including a 16 MiB file) directly on the primary, spanning
multiple automatic failback verification pages. It checks
the read-only assessment, drops Redis deliveries, starts, pauses and resumes
through Artisan, and exits workers after each provider write but before
the corresponding database commit. After each worker exits, the runner
simulates expiry of its fixture lock and advances the application clock.
It disconnects the fallback for 100 simulated days, verifies both copies,
then repeats adoption with a fallback-only conflict, retries after removing the
fixture and compares identities, digests and modification times.
It exercises the same failover, replacement, failback and deletion sequence. Workers
drain eligible adoption jobs with `--stop-when-empty` between sweeps.
`--extended` includes this scenario on a separate disposable stack.

`--scale` is a separate manual workload. It adopts an empty disk, writes one
managed file, then adds 1,000 primary-only fixtures. Three sweeps without
workers must stop at 1,000 outstanding items and four deliveries. Four Redis
workers then drain the mixed inventory, checking that the managed identity
survives and all 1,001 pairs verify. The reported duration excludes seeding
and initial admission; it uses simulated maintenance intervals.

The application clock advances between CLI operations and maintenance ticks, including
a 100-day jump. This tests old obligations, not a 100-day uptime soak. The test
invokes the package's monitor and sweep commands and starts fresh `--once`
workers against Redis. SDK requests, rclone and network failures are real.
This does not test a host scheduler or process supervisor.

The GitHub workflow is manual only. Choose **Actions → Storage resilience →
Run workflow** to run the extended scenario.
