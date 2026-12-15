<?php

// Fake SDK only for unit-testing the harness, in its own PHP subprocess.

namespace Aws\S3;

final class S3Client
{
    private string $role;

    public function __construct(array $configuration)
    {
        $this->role = str_contains($configuration['endpoint'], 'primary') ? 'PRIMARY' : 'FALLBACK';
    }

    private function record(string $operation): void
    {
        file_put_contents(getenv('CLEANUP_TEST_LOG'), $this->role.':'.$operation."\n", FILE_APPEND);
    }

    public function headBucket(array $arguments): void
    {
        $this->record('head');
        if (getenv('CLEANUP_TEST_CASE') === 'primary-unavailable' && $this->role === 'PRIMARY') {
            throw new \RuntimeException('Unavailable');
        }
    }

    public function getBucketVersioning(array $arguments): array
    {
        return match (getenv('CLEANUP_TEST_CASE')) {
            'enabled' => ['Status' => 'Enabled'],
            'suspended' => ['Status' => 'Suspended'],
            'unexpected-versioning' => ['Status' => 'Unexpected'],
            'unknown-versioning' => throw new \RuntimeException('Cannot establish versioning status'),
            default => [],
        };
    }

    public function getPaginator(string $operation, array $arguments): array
    {
        $key = getenv('CLEANUP_TEST_CASE') === 'wrong-prefix' ? 'outside/test.txt' : $arguments['Prefix'].'test.txt';

        return [['Contents' => [['Key' => $key]]]];
    }

    public function deleteObject(array $arguments): void
    {
        $this->record('delete:'.$arguments['Key']);
    }

    public function listObjectsV2(array $arguments): array
    {
        return ['Contents' => []];
    }
}

require dirname(__DIR__).'/Support/real-s3-objects.php';
