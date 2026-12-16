# Compatibility and legacy testing

## Targets

| Laravel | PHP tested | Status |
| --- | --- | --- |
| 13.x | 8.4 | Primary target |
| 12.x | 8.3 and 8.4 | Supported |
| 11.48+ within 11.x | 8.3 | Legacy compatibility only; framework security support ended |

All targets use the same filesystem, outbox, replication, and recovery code. Other PHP/framework combinations need their own verification before being advertised as tested. Laravel 12 uses normal Composer security blocking and receives framework security fixes until February 24, 2027 under the [Laravel support policy](https://laravel.com/docs/13.x/releases#support-policy).

## Existing storage adoption (1.1 development)

The optional S3 adapter must provide SDK models for `CopyObject.CopySourceIfMatch` and `PutObject.IfNoneMatch`. The disposable Laravel 13 suite uses unversioned VersityGW. An S3-compatible API alone does not establish server-side enforcement or preservation of object attributes. Test [the required capabilities](adoption.md#authorize-conditional-writes) on isolated storage for each provider.

## Laravel 11 Security Boundary

[Laravel 11 security support ended March 12, 2026](https://laravel.com/docs/13.x/releases#support-policy). Known advisories block Composer resolution of Laravel 11 under the default security policy. Passing compatibility tests does not establish that Laravel 11 is safe for production.

Only disposable Laravel 11 compatibility tests may use the exceptions below. [The manifest helper](https://github.com/ephort/resilient-storage/blob/main/.github/scripts/legacy-test-manifest.php) permits resolution for these exact IDs while keeping advisory blocking enabled. All exceptions remain visible to audits (`on-audit: false`), and audit failures still fail the command.

| Advisory ID | Framework issue |
| --- | --- |
| `PKSA-b41t-wbzk-9q51` | [TokenGuard authentication bypass](https://github.com/advisories/GHSA-f9x3-7vq9-cph6) |
| `PKSA-d5tc-s1qs-h781` | [Debug-page XSS](https://github.com/advisories/GHSA-jh5r-qr3c-85q8) |
| `PKSA-m5cs-t1y6-qpcs` | [Temporary signed-URL path confusion](https://github.com/advisories/GHSA-crmm-hgp2-wgrp) |
| `PKSA-3r5d-mb8f-1qw9` | [Email validation CRLF injection](https://github.com/advisories/GHSA-5vg9-5847-vvmq) |
| `PKSA-mdq4-51ck-6kdq` | Alternate record for the same email validation issue |
| `PKSA-yxbx-3c9s-cjt9` | [Concurrency process task-output injection](https://github.com/advisories/GHSA-63hm-g96r-2m2q) |
| `PKSA-nbbk-znnv-3y2b` | [Empty array key validation bypass](https://github.com/advisories/GHSA-cq3g-fj94-c8p3) |
| `PKSA-273f-gxck-7gpy` | [Crafted JSON request-body denial of service](https://github.com/advisories/GHSA-8h64-cpq2-9h2g) |
| `PKSA-4zx3-v5y3-4kd2` | [Upload validation bypass via colliding empty input](https://github.com/advisories/GHSA-hxc4-wvjf-r59p) |
| `PKSA-c3qv-pyjx-rn63` | [Blade Stringable attribute XSS](https://github.com/advisories/GHSA-hv67-wfqj-w9xv) |
| `PKSA-zqv1-wb2k-m778` | [JSON Schema reference-chain denial of service](https://github.com/advisories/GHSA-cgwv-q695-mj8g) |
| `PKSA-6gnv-zb3x-x4nv` | [Nested sometimes validation bypass](https://github.com/advisories/GHSA-f3ph-5p6j-34xr) |
| `PKSA-nrwf-drgv-dtyn` | [MySQL/MariaDB exists validation type confusion](https://github.com/advisories/GHSA-wwq3-m3j5-wv66) |
| `PKSA-7fhc-d1t3-wccc` | [Loose-comparison in validation bypass](https://github.com/advisories/GHSA-h2hg-mfj4-rg7q) |
| `PKSA-4wqj-2k6d-zyg3` | [Storage signed-URL mode confusion](https://github.com/advisories/GHSA-gvpq-g4gw-8p4x) |
| `PKSA-3x2y-3rbt-8qtd` | [Blade dynamic-component attribute XSS](https://github.com/advisories/GHSA-9966-43cq-4mpr) |
| `PKSA-xggw-63vc-6cjz` | [Unicode email-domain validation denial of service](https://github.com/advisories/GHSA-cvfq-f547-rv2g) |
| `PKSA-zz6c-99qn-3hnd` | [Cached Markdown view encoding bypass](https://github.com/advisories/GHSA-5xc4-gpwg-p8wq) |
| `PKSA-2jm5-zg8t-gmsk` | [TrustProxies host-header IP spoofing](https://github.com/advisories/GHSA-559m-v249-7qw2) |
| `PKSA-gzfy-jkc7-87gz` | [PostgreSQL query-grammar SQL injection](https://github.com/advisories/GHSA-hmj2-jgmw-v4m4) |
| `PKSA-z7tc-rpn4-1cc2` | [Signed-URL expiry bypass via numeric route parameters](https://github.com/advisories/GHSA-6rv8-qj5v-p8ch) |
| `PKSA-ttj4-387d-f4dg` | [Temporary signed-URL expiration bypass](https://github.com/advisories/GHSA-v5ch-g375-82r6) |
| `PKSA-ckqv-7yzv-gvdp` | [Sanctum guard user confusion in eager relations](https://github.com/advisories/GHSA-vfxr-r8f8-gfmp) |
| `PKSA-qvhs-ry2j-51w5` | [Eloquent normalized-attribute mass-assignment bypass](https://github.com/advisories/GHSA-6pxv-c29g-cc5h) |
| `PKSA-16fm-tg19-kz9f` | [Decimal-validation regex denial of service](https://github.com/laravel/framework/security/advisories/GHSA-h84h-g58v-xg2h) |
| `PKSA-3hwq-8887-7jyg` | [TrustProxies prefix URL/password-reset poisoning](https://github.com/laravel/framework/security/advisories/GHSA-mgcq-m6gm-6rf9) |
| `PKSA-5dj2-fd25-jhbd` | [Wildcard validation-message memory exhaustion](https://github.com/laravel/framework/security/advisories/GHSA-95r9-r7qm-3h5q) |
| `PKSA-72qz-99bg-gc1h` | [Distinct-validation denial of service](https://github.com/laravel/framework/security/advisories/GHSA-jrc9-gpx2-4p3r) |
| `PKSA-7567-ypy7-f3yn` | [Numeric-validation exponent resource exhaustion](https://github.com/laravel/framework/security/advisories/GHSA-c25c-x5r7-2v5m) |
| `PKSA-8xww-thk8-8pd2` | [Distinct-validation bypass with invalid UTF-8 keys](https://github.com/laravel/framework/security/advisories/GHSA-c7rh-m4h3-jw44) |
| `PKSA-9k58-88tz-n56v` | [Distinct-validation bypass with empty keys](https://github.com/laravel/framework/security/advisories/GHSA-w89r-9vfr-qfrm) |
| `PKSA-h3t8-9js4-fnmt` | [Same-origin redirect bypass via URL-parser mismatch](https://github.com/laravel/framework/security/advisories/GHSA-fm9p-5jp3-v552) |
| `PKSA-sgm8-1xcp-bj7c` | [Broadcasting JSONP authentication-token leakage](https://github.com/laravel/framework/security/advisories/GHSA-ww2c-pqp9-rvrq) |
| `PKSA-sr9t-nhyt-2gqs` | [Fluent validation scope/predicate confusion](https://github.com/laravel/framework/security/advisories/GHSA-ch34-gjmh-c4hp) |
| `PKSA-t3j2-z489-s8s7` | [Query-helper operator injection](https://github.com/laravel/framework/security/advisories/GHSA-4829-mfp9-g3rr) |
| `PKSA-wc5q-4dzj-9kcd` | [Trusted-proxy prefix/password-reset token leakage](https://github.com/laravel/framework/security/advisories/GHSA-584h-q53v-xhgf) |
| `PKSA-xdzw-wz88-g4fr` | [Vite HTML injection](https://github.com/laravel/framework/security/advisories/GHSA-ghf7-h74p-xxrm); Laravel 11 affected range disputed |

The helper accepts only package-test manifests and blank Laravel 11 fixtures. It rejects consuming applications and Laravel 12/13 fixtures, requires a separate output path, and pins the test framework to `^11.48`. Package test manifests and their temporary lockfiles are removed on exit; blank fixtures are deleted after installation tests. The committed package manifest and lockfile have no advisory exceptions. Laravel 12 and 13 jobs use normal Composer security policy.

New and unrelated advisories block resolution. Any additional exception requires independent review and explicit approval. Never copy these exceptions into applications, installation instructions, or global Composer settings. The helper checks manifest identity; callers must isolate the test environment.

**Vite range discrepancy:** for `PKSA-xdzw-wz88-g4fr` /
`GHSA-ghf7-h74p-xxrm`, Packagist reports `<12.76.0`, which includes Laravel 11,
while the publisher lists `>=12.0.0,<12.76.0` and
`>=13.0.0,<13.46.0`. The test-only exception does not resolve whether Laravel 11 is affected.

## Development Matrix

Use Composer 2.10+ for scoped `config.policy.advisories.ignore-id` support. Run one target per disposable checkout with the indicated PHP runtime. The Laravel 12 and 13 installers update the lockfile. **Configure a [dedicated disposable MySQL database](../CONTRIBUTING.md#local-checks) first:** package and installation tests run `migrate:fresh`, dropping all tables.

Run `composer validate --strict` before choosing one of these commands:

```bash
# PHP 8.3 shell; selects Testbench 9 and keeps Pest 4 / Larastan 3.
bash .github/scripts/install-test-dependencies.sh 11 highest

# PHP 8.3 or 8.4 shell; selects Testbench 10 without advisory exceptions.
bash .github/scripts/install-test-dependencies.sh 12 highest

# PHP 8.4 shell; selects Testbench 11.
bash .github/scripts/install-test-dependencies.sh 13 highest
```

Use `lowest` instead of `highest` for the minimum dependency gate. The Laravel 11 installer uses a temporary manifest beside `composer.json` so autoload paths remain correct, then removes that manifest and its lockfile. It leaves the committed Laravel 13 lockfile unchanged; a later `composer install` restores that lockfile's target rather than selecting Laravel 11.

For each target and dependency set, run:

```bash
composer format:test
composer analyse
composer test:filesystem
composer test:replication
composer test
LARAVEL_VERSION=12 composer test:installation # use the selected target: 11, 12, or 13
```

CI runs all eight combinations with MySQL 8.4, Redis 7, VersityGW 1.8.0 and rclone 1.70.3. To include those integrations locally, set `RUN_REDIS_INTEGRATION=1`, `REDIS_HOST` and `REDIS_PORT` for a disposable Redis instance with PHP `redis` enabled. For VersityGW, create two disposable buckets and set `RUN_S3_INTEGRATION=1` and the `S3_TEST_*` variables shown in the [test workflow](https://github.com/ephort/resilient-storage/blob/main/.github/workflows/tests.yml).

When sharing local services, run matrix suites sequentially to avoid exhausting the server's connection limit. Concurrent S3 tests need separate source/target bucket pairs because staging-cleanup assertions inspect the entire target bucket. The Laravel 11 lowest-dependency target also exercises Carbon 2; time-sensitive tests use `setStorageTestNow()` to freeze both immutable package time and mutable Eloquent timestamps.

Blank-installation tests obtain the matching Laravel skeleton without running scripts before dependencies exist, apply legacy exceptions only to a temporary Laravel 11 manifest, then install the package through Composer discovery. They run the skeleton lifecycle scripts, apply package-owned migrations without publication, initialize a logical disk, and exercise a write to both physical backends.
