# Contributing to Resilient Storage

Fork [ephort/resilient-storage](https://github.com/ephort/resilient-storage) and work on a branch. Keep each pull request focused. Describe the behavior change, add a regression test for bug fixes, update relevant documentation, and list the checks you ran. Contributions are licensed under MIT.

## Local checks

The committed lockfile targets Laravel 13 on PHP 8.4. Use Composer 2.10+, PHP with `pdo_mysql`, and MySQL (CI uses 8.4). Enable `pcntl` for concurrency tests. Run commands from the repository root.

**Use a disposable database.** Package and installation tests run `migrate:fresh`, which drops all tables. Create an empty database and a user with privileges only on that database. Adjust these example values before running tests:

```bash
export DB_CONNECTION=mysql DB_HOST=127.0.0.1 DB_PORT=3306
export DB_DATABASE=resilient_storage_test DB_USERNAME=storage_test DB_PASSWORD=test_only

composer install
composer validate --strict
composer format:test
composer analyse
composer test
```

Run `composer format` after editing PHP, then repeat the checks. For focused suites or a fresh Laravel installation:

```bash
composer test:filesystem
composer test:replication
LARAVEL_VERSION=13 composer test:installation
```

## Optional integration tests

Use only disposable Redis instances and test buckets. To exercise Redis queue loss with Docker and the PHP `redis` extension:

```bash
docker run -d --rm --name resilient-storage-test-redis -p 127.0.0.1:6380:6379 redis:7-alpine
RUN_REDIS_INTEGRATION=1 REDIS_HOST=127.0.0.1 REDIS_PORT=6380 \
    vendor/bin/pest tests/Integration/RedisQueueLossTest.php
docker stop resilient-storage-test-redis
```

See the [development matrix](docs/compatibility.md#development-matrix) for other PHP/Laravel versions and VersityGW integration. For failover and recovery under real network faults, follow the [resilience test instructions](https://github.com/ephort/resilient-storage/blob/main/tests/Resilience/README.md).
