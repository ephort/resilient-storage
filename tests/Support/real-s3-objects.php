<?php

use Aws\S3\S3Client;

// Standalone SDK preflight/cleanup in the disposable blank Laravel application.
require dirname(__DIR__, 2).'/vendor/autoload.php';

$mode = $argv[1] ?? '';
$prefix = getenv('RESILIENT_S3_ACCEPTANCE_PREFIX');
if (! in_array($mode, ['check', 'cleanup'], true)
    || ! is_string($prefix) || ! preg_match('~^resilient-acceptance/[a-f0-9]{24}$~', $prefix)) {
    fwrite(STDERR, "Invalid isolated S3 object scope.\n");
    exit(1);
}

$removed = 0;
$errors = [];
foreach (['PRIMARY', 'FALLBACK'] as $role) {
    try {
        $client = new S3Client([
            'version' => 'latest',
            'region' => getenv("{$role}_S3_REGION"),
            'endpoint' => getenv("{$role}_S3_ENDPOINT"),
            'use_path_style_endpoint' => true,
            'credentials' => [
                'key' => getenv("{$role}_S3_KEY"),
                'secret' => getenv("{$role}_S3_SECRET"),
            ],
            'retries' => 0,
            'http' => ['timeout' => 10, 'connect_timeout' => 3, 'proxy' => ''],
        ]);
        $bucket = getenv("{$role}_S3_BUCKET");
        $client->headBucket(['Bucket' => $bucket]);
        $versioning = $client->getBucketVersioning(['Bucket' => $bucket]);
        if (($versioning['Status'] ?? '') !== '') {
            throw new RuntimeException('Use an unversioned test bucket.');
        }
        foreach ($client->getPaginator('ListObjectsV2', ['Bucket' => $bucket, 'Prefix' => $prefix.'/']) as $page) {
            foreach ($page['Contents'] ?? [] as $object) {
                if ($mode === 'check' || ! str_starts_with($object['Key'], $prefix.'/')) {
                    throw new RuntimeException('The unique test prefix must be empty before starting.');
                }
                $client->deleteObject(['Bucket' => $bucket, 'Key' => $object['Key']]);
                $removed++;
            }
        }
        $remaining = $client->listObjectsV2(['Bucket' => $bucket, 'Prefix' => $prefix.'/', 'MaxKeys' => 1]);
        if (count($remaining['Contents'] ?? []) > 0) {
            throw new RuntimeException('Objects remain in the test prefix.');
        }
    } catch (Throwable $failure) {
        // Never let primary failure skip fallback cleanup. Provider error bodies
        // can include signed URLs, so report only role and exception class.
        $errors[] = $role.' ('.$failure::class.')';
    }
}
if ($errors !== []) {
    fwrite(STDERR, 'Scoped S3 '.$mode.' failed on '.implode(', ', $errors).". Both targets were attempted; no bucket settings changed.\n");
    exit(1);
}
echo json_encode(['mode' => $mode, 'removed' => $removed, 'empty' => true], JSON_THROW_ON_ERROR)."\n";
