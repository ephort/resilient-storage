# Real-S3 package acceptance

This opt-in runner exercises failover, replication, readiness and recovery against two real S3-compatible providers in a disposable Laravel application. Test application-specific uploads, retrieval, authorization and deletion separately through Laravel’s `Storage` API.

## Prerequisites and boundaries

- A clean Git checkout of the repository with a valid `HEAD`. The Composer distribution excludes the test runners.
- Python 3.9+, Git, Composer and rclone 1.70+ on `PATH`.
- **PHP 8.4.x exactly**: the runner accepts `80400 <= PHP_VERSION_ID < 80500` and requires `pdo_mysql` and `redis`. The selected PHP also needs the extensions required by Laravel 13 and Composer's resolved dependencies.
- Docker with a running **local Unix-socket daemon**. The runner checks the effective Docker context, including `DOCKER_CONTEXT` precedence over `DOCKER_HOST`, and rejects remote/TCP/SSH daemons. It starts isolated `mysql:8.4` and `redis:7-alpine` containers with loopback-only, randomly assigned host ports.
- Two existing, dedicated, **private, unversioned** test buckets, with credentials permitting bucket head, `GetBucketVersioning`, object listing, and object get/head/put/delete. Do not use production buckets. Versioning must never have been enabled: both `Enabled` and `Suspended` are rejected, as are unexpected nonempty statuses or inability to establish the bucket's versioning state.
- Network access to Composer packages, Docker images and both S3 endpoints. Establish any required VPN or endpoint tunnel yourself.

The runner never manages Kubernetes, creates buckets/users/policies, or changes bucket settings. Primary must be a non-loopback HTTPS origin. Fallback must be HTTPS, except that HTTP is allowed for `localhost`, `127.0.0.1` or `::1`. Origins cannot contain credentials, paths beyond `/`, queries or fragments; primary and fallback must have different hostname/port authorities.

The source checkout remains a Composer library: **no production `laravel/framework` dependency or application skeleton is added**. The runner snapshots current package source (including nonignored untracked files), excluding dependencies, `.env*` files, cached configuration and runtime directories, and rejects source symlinks. It creates a blank Laravel 13 fixture with Composer and installs the snapshot through a nonsymlinked path repository. Framework and S3-adapter dependencies are fixture-only. Original repository manifests, installed dependencies and consuming application projects are untouched.

## Credentials and invocation

Supply all ten variables through the environment or an owner-only literal credentials file **outside the repository**:

```dotenv
PRIMARY_S3_ENDPOINT=https://primary.example.test
PRIMARY_S3_REGION=primary-region
PRIMARY_S3_BUCKET=dedicated-primary-test
PRIMARY_S3_KEY=replace-with-test-access-key
PRIMARY_S3_SECRET=replace-with-test-secret
FALLBACK_S3_ENDPOINT=https://fallback.example.test
FALLBACK_S3_REGION=fallback-region
FALLBACK_S3_BUCKET=dedicated-fallback-test
FALLBACK_S3_KEY=replace-with-test-access-key
FALLBACK_S3_SECRET=replace-with-test-secret
```

Use `chmod 600` for the file. It accepts literal assignments, optional `export`, quoting and comments; it is parsed as data, never sourced as shell code. Only the ten named variables are accepted. File values override matching environment values; do not commit credentials.

From the package root:

```sh
python3 tests/Support/run-real-s3-acceptance.py \
  --allow-remote-writes \
  --credentials-file "$HOME/.config/resilient-storage/acceptance.env"
```

Omit `--credentials-file` when all ten values are already exported. **`--allow-remote-writes` is mandatory**: this test really uploads and deletes objects.

Optional flags:

| Flag | Purpose |
| --- | --- |
| `--php /path/to/php` | Select PHP 8.4; otherwise uses `PHP_BIN`, then `php`. |
| `--artifacts-dir /external/directory` | Use an existing parent directory outside the checkout for the private run directory; otherwise uses the system temporary directory. |
| `--keep-app` | Retain the disposable application and its dependencies for investigation. |
| `--wait-for-endpoints` | Pause after local infrastructure starts so the operator can establish endpoint connectivity, then press Enter. |

The runner injects an isolated environment instead of inheriting application/deployment settings. Database, Redis, storage, spool and configuration-cache locations belong to the fixture. Automatic transitions start disabled and are enabled only within the exercise; no production configuration or activation changes are made.

## What is exercised

The package's logical filesystem, independent workers and recovery commands run with real MySQL, Redis, rclone and S3:

- Synchronous replication, deferred asynchronous replication and durable backlog convergence.
- Matching bytes, MIME/checksum/private-visibility metadata, and anonymous known-object access denial on both providers.
- Genuine missing-object behavior without failover, readiness verification, refusal to promote an unverified fallback, and authentication failures that fail closed.
- Pre-outage object reads and streams, request-time failover, replacement/new writes and deletion tombstones during primary outage.
- Sticky fallback after primary restoration, stale-data/resurrection prevention, recovery thresholds and finalizer backlog guards.
- Writes during recovery, reconciliation, verified automatic failback, final matching content and deletion on both providers.

A loopback CONNECT fault gate forwards opaque TLS bytes without terminating TLS or disabling certificate verification. It only accepts configured HTTPS authorities, rejects new primary tunnels and interrupts existing primary tunnels during the simulated outage while leaving fallback available. A successful run must observe denied primary tunnels, not merely report passing assertions.

This proves a controlled client-path outage against real providers, not an actual provider or cluster failure.

## Artifacts, cleanup and failures

Each run prints its private `resilient-s3-acceptance-*` artifact directory (mode `0700`). Remote writes are restricted to a fresh `resilient-acceptance/<24-lowercase-hex>/` prefix in each bucket; preflight requires that exact prefix to be empty.

- `results.json` records pass/failure, cleanup errors, package commit and dirty-source indicator, prefix, nonsecret targets, runtime versions/assertion count, and proxy counters.
- `isolation.json` records the run identity, container ports and targets.
- `acceptance.log` contains successful exercise output. Failed exercise details are reported through the runner's failure output/report.

Access keys and secrets are redacted from command output, but artifacts still contain infrastructure names, endpoints and fixture state. Keep them private and review before sharing. The source snapshot remains available; the disposable `app` is removed unless `--keep-app` is set.

On normal exit, test failure or a handled interruption, the runner restores the fault gate and attempts exact-prefix cleanup on **both providers independently**. A primary failure does not skip fallback cleanup. Cleanup checks versioning again, deletes only scoped objects, and verifies the prefix is empty; unsafe or unknown versioning fails closed rather than deleting. Owned containers are removed only after their run label is checked. Interrupted/timed-out managed commands have their child process groups terminated.

Exit status is zero only when the exercise passes **and** cleanup succeeds. Inspect `results.json`, particularly `cleanup_errors`; passing assertions alone are insufficient.

**Cleanup is best effort, not crash-proof.** `SIGKILL`, host failure, daemon loss or unreachable providers can leave scoped objects, containers or local artifacts, and may prevent a final report. Preserve the printed run directory and exact prefix. Restore connectivity, inspect both buckets independently and remove only that run's prefix after confirming its identity and unversioned status. Inspect container names/labels against the run ID before removing only matching resources. Do not delete whole buckets, broad prefixes or unrelated containers. Retain credentials/connectivity until cleanup is confirmed; the runner is not a general orphan sweeper.

## Evidence and routine checks

Use `results.json` to confirm what passed for the recorded source, runtime and provider pair. A successful run does not establish compatibility with other environments, backup adequacy or production readiness.

Run the local safety checks without provider credentials or Docker:

```sh
python3 -m unittest discover -s tests/Support -p test_real_s3_acceptance.py
vendor/bin/pest tests/Unit/RealS3CleanupTest.php
```

These checks do not run the remote-provider exercise.
