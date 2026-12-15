# Changelog

## 1.0.0

First public release of Ephort Resilient Storage.

- Use Laravel's filesystem API with a preferred disk and a fallback disk. Automatic failover and failback are opt-in.
- Record mutations in MySQL with operation IDs, generations and deletion markers. Redis workers use rclone to replicate pending changes.
- Pause replication during confirmed provider outages without spending the affected objects' retry budgets. Resume gradually after sustained healthy probes.
- Verify replicas before automatic failback and repeat verification if writes invalidate the result.
- Install through Laravel package discovery, with migration loading, worker commands and optional scheduled maintenance.

See [installation](docs/installation.md) for the initial setup and [compatibility](docs/compatibility.md) for supported Laravel and PHP versions.
