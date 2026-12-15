<?php

declare(strict_types=1);

$source = $argv[1] ?? null;
$target = $argv[2] ?? null;

if (! is_string($source) || ! is_string($target) || realpath($source) === realpath($target)) {
    throw new InvalidArgumentException('Distinct source and temporary target manifests are required.');
}

$manifest = json_decode(file_get_contents($source), true, flags: JSON_THROW_ON_ERROR);
$framework = $manifest['require']['laravel/framework'] ?? null;

if (($manifest['name'] ?? null) !== 'ephort/resilient-storage'
    && (($manifest['name'] ?? null) !== 'laravel/laravel' || ! is_string($framework) || ! str_starts_with($framework, '^11.'))) {
    throw new InvalidArgumentException('Only package tests and blank Laravel 11 fixtures may use legacy exceptions.');
}

$manifest['require']['laravel/framework'] = '^11.48';
$manifest['config']['policy']['advisories']['block'] = true;
$manifest['config']['policy']['advisories']['audit'] = 'fail';

// Approved only for isolated Laravel 11 compatibility tests; retain audit reporting.
foreach ([
    'PKSA-b41t-wbzk-9q51', // TokenGuard authentication bypass.
    'PKSA-d5tc-s1qs-h781', // Debug-page XSS.
    'PKSA-m5cs-t1y6-qpcs', // Temporary signed-URL path confusion.
    'PKSA-3r5d-mb8f-1qw9', // Email validation CRLF injection.
    'PKSA-mdq4-51ck-6kdq', // Alternate advisory for email validation CRLF injection.
    'PKSA-yxbx-3c9s-cjt9', // Concurrency process task-output injection.
    'PKSA-nbbk-znnv-3y2b', // Empty array key validation bypass.
    'PKSA-273f-gxck-7gpy', // Crafted JSON request-body denial of service.
    'PKSA-4zx3-v5y3-4kd2', // Upload validation bypass via colliding empty input.
    'PKSA-c3qv-pyjx-rn63', // Blade Stringable attribute XSS.
    'PKSA-zqv1-wb2k-m778', // JSON Schema reference-chain denial of service.
    'PKSA-6gnv-zb3x-x4nv', // Nested sometimes validation bypass.
    'PKSA-nrwf-drgv-dtyn', // MySQL/MariaDB exists validation type confusion.
    'PKSA-7fhc-d1t3-wccc', // Loose-comparison in validation bypass.
    'PKSA-4wqj-2k6d-zyg3', // Storage signed-URL mode confusion.
    'PKSA-3x2y-3rbt-8qtd', // Blade dynamic-component attribute XSS.
    'PKSA-xggw-63vc-6cjz', // Unicode email-domain validation denial of service.
    'PKSA-zz6c-99qn-3hnd', // Cached Markdown view encoding bypass.
    'PKSA-2jm5-zg8t-gmsk', // TrustProxies host-header IP spoofing.
    'PKSA-gzfy-jkc7-87gz', // PostgreSQL query-grammar SQL injection.
    'PKSA-z7tc-rpn4-1cc2', // Signed-URL expiry bypass via numeric route parameters.
    'PKSA-ttj4-387d-f4dg', // Temporary signed-URL expiration bypass.
    'PKSA-ckqv-7yzv-gvdp', // Sanctum guard user confusion in eager relations.
    'PKSA-qvhs-ry2j-51w5', // Eloquent normalized-attribute mass-assignment bypass.
    'PKSA-16fm-tg19-kz9f', // Decimal-validation regex denial of service.
    'PKSA-3hwq-8887-7jyg', // TrustProxies prefix URL/password-reset poisoning.
    'PKSA-5dj2-fd25-jhbd', // Wildcard validation-message memory exhaustion.
    'PKSA-72qz-99bg-gc1h', // Distinct-validation denial of service.
    'PKSA-7567-ypy7-f3yn', // Numeric-validation exponent resource exhaustion.
    'PKSA-8xww-thk8-8pd2', // Distinct-validation bypass with invalid UTF-8 keys.
    'PKSA-9k58-88tz-n56v', // Distinct-validation bypass with empty keys.
    'PKSA-h3t8-9js4-fnmt', // Same-origin redirect bypass via URL-parser mismatch.
    'PKSA-sgm8-1xcp-bj7c', // Broadcasting JSONP authentication-token leakage.
    'PKSA-sr9t-nhyt-2gqs', // Fluent validation scope/predicate confusion.
    'PKSA-t3j2-z489-s8s7', // Query-helper operator injection.
    'PKSA-wc5q-4dzj-9kcd', // Trusted-proxy prefix/password-reset token leakage.
    'PKSA-xdzw-wz88-g4fr', // Vite HTML injection; Laravel 11 range disputed.
] as $advisory) {
    $manifest['config']['policy']['advisories']['ignore-id'][$advisory] = [
        'on-audit' => false,
        'reason' => 'Isolated Laravel 11 legacy compatibility testing only; not production security approval.',
    ];
}

if (file_put_contents($target, json_encode($manifest, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR)."\n") === false) {
    throw new RuntimeException('The temporary legacy test manifest could not be written.');
}
