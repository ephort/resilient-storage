<?php

use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Replication\RcloneReplicationExecutor;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Illuminate\Support\Facades\Process;
use Illuminate\Support\Str;

beforeEach(function (): void {
    if (getenv('RUN_S3_INTEGRATION') !== '1') {
        $this->markTestSkipped('Set RUN_S3_INTEGRATION=1 to run the VersityGW integration suite.');
    }

    $test = [
        'endpoint' => getenv('S3_TEST_ENDPOINT') ?: 'http://127.0.0.1:7070',
        'access_key' => getenv('S3_TEST_ACCESS_KEY') ?: 'resilient-test',
        'secret_key' => getenv('S3_TEST_SECRET_KEY') ?: 'resilient-test-secret',
        'source_bucket' => getenv('S3_TEST_SOURCE_BUCKET') ?: 'resilient-source',
        'target_bucket' => getenv('S3_TEST_TARGET_BUCKET') ?: 'resilient-target',
        'prefix' => 'phase-4/'.Str::uuid(),
    ];

    config()->set([
        'resilient-storage.integration_test' => $test,
        'resilient-storage.visibility.backends.versity-source' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'public',
        ],
        'resilient-storage.visibility.backends.versity-target' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'public',
        ],
        'filesystems.disks.versity-source' => versityDiskConfiguration(
            $test['source_bucket'],
            $test['endpoint'],
            $test['access_key'],
            $test['secret_key'],
        ),
        'filesystems.disks.versity-target' => versityDiskConfiguration(
            $test['target_bucket'],
            $test['endpoint'],
            $test['access_key'],
            $test['secret_key'],
        ),
        'resilient-storage.timeouts.job' => 60,
        'resilient-storage.timeouts.process' => 45,
        'resilient-storage.timeouts.process_idle' => 5,
    ]);
});

afterEach(function (): void {
    if (getenv('RUN_S3_INTEGRATION') !== '1') {
        return;
    }
    $test = versityTestConfiguration();

    versityAws($test, [
        's3', 'rm', "s3://{$test['source_bucket']}/{$test['prefix']}", '--recursive', '--only-show-errors',
    ]);
    versityAws($test, [
        's3', 'rm', "s3://{$test['target_bucket']}/{$test['prefix']}", '--recursive', '--only-show-errors',
    ]);
});

it('copies verified bytes metadata and declared visibility through a private staging object', function (): void {
    // Arrange
    $test = versityTestConfiguration();
    $path = "{$test['prefix']}/public document.txt";
    $contents = "versity phase four\0payload";
    $checksum = hash('sha256', $contents);
    $operationUuid = (string) Str::uuid();
    $sourceFile = versityTemporaryFile($contents);
    $downloadFile = versityTemporaryFile('');
    versityAws($test, [
        's3api', 'put-object',
        '--bucket', $test['source_bucket'],
        '--key', $path,
        '--body', $sourceFile,
        '--content-type', 'text/plain',
        '--metadata', implode(',', [
            'customer=42',
            'resilient-generation=7',
            "resilient-checksum={$checksum}",
            "resilient-operation-uuid={$operationUuid}",
            'resilient-visibility=public',
        ]),
    ]);
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    try {
        // Act
        $copied = $executor->copyObject(
            sourceDisk: 'versity-source',
            targetDisk: 'versity-target',
            path: $path,
            expectedIdentity: new ReplicationIdentity(
                generation: 7,
                checksum: $checksum,
                contentType: 'text/plain',
                visibility: 'public',
                metadata: ['customer' => '42'],
                operationUuid: $operationUuid,
            ),
        );
        if (! $copied->successful) {
            throw new RuntimeException($copied->message);
        }
        $head = versityAws($test, [
            's3api', 'head-object', '--bucket', $test['target_bucket'], '--key', $path,
        ]);
        versityAws($test, [
            's3api', 'get-object', '--bucket', $test['target_bucket'], '--key', $path, $downloadFile,
        ]);
        $staging = versityAws($test, [
            's3api', 'list-objects-v2', '--bucket', $test['target_bucket'],
            '--prefix', '.resilient-storage/replication/',
        ]);
        $verified = $executor->verifyOneWay(
            sourceDisk: 'versity-source',
            targetDisk: 'versity-target',
            scope: new ReplicationScope($test['prefix']),
        );
        $inspected = $executor->inspectObjectIdentity('versity-target', $path);

        // Assert
        expect($copied->successful)->toBeTrue()
            ->and(file_get_contents($downloadFile))->toBe($contents)
            ->and($head['ContentType'] ?? null)->toBe('text/plain')
            ->and($head['Metadata'] ?? [])->toMatchArray([
                'customer' => '42',
                'resilient-generation' => '7',
                'resilient-checksum' => $checksum,
                'resilient-operation-uuid' => $operationUuid,
                'resilient-visibility' => 'public',
            ])
            ->and($staging['Contents'] ?? [])->toBe([])
            ->and($verified->successful)->toBeTrue()
            ->and($inspected->matches($operationUuid, 7, $checksum))->toBeTrue();
    } finally {
        @unlink($sourceFile);
        @unlink($downloadFile);
    }
});

it('does not overwrite the target when authoritative bytes fail checksum validation', function (): void {
    // Arrange
    $test = versityTestConfiguration();
    $path = "{$test['prefix']}/mismatch.txt";
    $sourceFile = versityTemporaryFile('corrupt source');
    $targetFile = versityTemporaryFile('last correct replica');
    $downloadFile = versityTemporaryFile('');
    versityAws($test, [
        's3api', 'put-object', '--bucket', $test['source_bucket'], '--key', $path, '--body', $sourceFile,
    ]);
    versityAws($test, [
        's3api', 'put-object', '--bucket', $test['target_bucket'], '--key', $path, '--body', $targetFile,
    ]);
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    try {
        // Act
        $result = $executor->copyObject(
            sourceDisk: 'versity-source',
            targetDisk: 'versity-target',
            path: $path,
            expectedIdentity: new ReplicationIdentity(3, hash('sha256', 'expected source')),
        );
        versityAws($test, [
            's3api', 'get-object', '--bucket', $test['target_bucket'], '--key', $path, $downloadFile,
        ]);

        // Assert
        expect($result->successful)->toBeFalse()
            ->and($result->retryable)->toBeFalse()
            ->and(file_get_contents($downloadFile))->toBe('last correct replica');
    } finally {
        @unlink($sourceFile);
        @unlink($targetFile);
        @unlink($downloadFile);
    }
});

it('recognizes never-written keys as absent and deletes them idempotently', function (): void {
    // Arrange
    $test = versityTestConfiguration();
    $path = "{$test['prefix']}/never-written.txt";
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    foreach (['versity-source', 'versity-target'] as $disk) {
        // Act
        $identity = $executor->inspectObjectIdentity($disk, $path);
        $firstDelete = $executor->deleteObject($disk, $path, 1);
        $secondDelete = $executor->deleteObject($disk, $path, 1);

        // Assert
        expect($identity->successful)->toBeTrue()
            ->and($identity->exists)->toBeFalse()
            ->and($firstDelete->successful)->toBeTrue()
            ->and($secondDelete->successful)->toBeTrue();
    }
});

it('preserves child objects newer generations and untagged files during guarded deletion', function (): void {
    // Arrange
    $test = versityTestConfiguration();
    $prefixOnly = "{$test['prefix']}/prefix-only.txt";
    $child = "{$prefixOnly}/child.txt";
    $newer = "{$test['prefix']}/newer.txt";
    $untagged = "{$test['prefix']}/untagged.txt";
    $contents = 'keep these bytes';
    $sourceFile = versityTemporaryFile($contents);
    $downloadFile = versityTemporaryFile('');
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    try {
        foreach ([$child, $newer, $untagged] as $path) {
            versityAws($test, [
                's3api', 'put-object',
                '--bucket', $test['target_bucket'], '--key', $path, '--body', $sourceFile,
                ...($path === $newer ? ['--metadata', 'resilient-generation=7'] : []),
            ]);
        }

        // Act
        $prefixIdentity = $executor->inspectObjectIdentity('versity-target', $prefixOnly);
        $prefixDelete = $executor->deleteObject('versity-target', $prefixOnly, 6);
        $newerIdentity = $executor->inspectObjectIdentity('versity-target', $newer);
        $newerDelete = $executor->deleteObject('versity-target', $newer, 6);
        $untaggedDelete = $executor->deleteObject('versity-target', $untagged, 6);

        // Assert
        expect($prefixIdentity->successful)->toBeTrue()
            ->and($prefixIdentity->exists)->toBeFalse()
            ->and($prefixDelete->successful)->toBeTrue()
            ->and($newerIdentity->exists)->toBeTrue()
            ->and($newerIdentity->generation)->toBe(7)
            ->and($newerDelete->successful)->toBeFalse()
            ->and($newerDelete->retryable)->toBeFalse()
            ->and($untaggedDelete->successful)->toBeFalse()
            ->and($untaggedDelete->retryable)->toBeFalse();
        foreach ([$child, $newer, $untagged] as $path) {
            versityAws($test, [
                's3api', 'get-object',
                '--bucket', $test['target_bucket'], '--key', $path, $downloadFile,
            ]);
            expect(file_get_contents($downloadFile))->toBe($contents);
        }
    } finally {
        @unlink($sourceFile);
        @unlink($downloadFile);
    }
});

it('recognizes a deleted tagged object as absent on subsequent attempts', function (): void {
    // Arrange
    $test = versityTestConfiguration();
    $path = "{$test['prefix']}/delete-twice.txt";
    $sourceFile = versityTemporaryFile('delete these bytes');
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    try {
        versityAws($test, [
            's3api', 'put-object',
            '--bucket', $test['target_bucket'], '--key', $path, '--body', $sourceFile,
            '--metadata', 'resilient-generation=3',
        ]);

        // Act
        $firstDelete = $executor->deleteObject('versity-target', $path, 3);
        $identity = $executor->inspectObjectIdentity('versity-target', $path);
        $secondDelete = $executor->deleteObject('versity-target', $path, 3);

        // Assert
        expect($firstDelete->successful)->toBeTrue()
            ->and($identity->successful)->toBeTrue()
            ->and($identity->exists)->toBeFalse()
            ->and($secondDelete->successful)->toBeTrue();
    } finally {
        @unlink($sourceFile);
    }
});

/** @return array<string, bool|string> */
function versityDiskConfiguration(string $bucket, string $endpoint, string $key, string $secret): array
{
    return [
        'driver' => 's3',
        'bucket' => $bucket,
        'endpoint' => $endpoint,
        'key' => $key,
        'secret' => $secret,
        'region' => 'us-east-1',
        'use_path_style_endpoint' => true,
    ];
}

/** @return array{endpoint: string, access_key: string, secret_key: string, source_bucket: string, target_bucket: string, prefix: string} */
function versityTestConfiguration(): array
{
    return config()->array('resilient-storage.integration_test');
}

/** @param array{endpoint: string, access_key: string, secret_key: string, source_bucket: string, target_bucket: string, prefix: string} $test
 * @param  list<string>  $arguments
 * @return array<string, mixed>
 */
function versityAws(array $test, array $arguments): array
{
    $result = Process::env([
        'AWS_ACCESS_KEY_ID' => $test['access_key'],
        'AWS_SECRET_ACCESS_KEY' => $test['secret_key'],
        'AWS_DEFAULT_REGION' => 'us-east-1',
    ])->timeout(30)->run([
        'aws', '--no-cli-pager', '--endpoint-url', $test['endpoint'], ...$arguments,
    ]);

    if (! $result->successful()) {
        throw new RuntimeException(trim($result->errorOutput()) ?: 'AWS CLI command failed.');
    }
    $output = trim($result->output());

    return $output === '' ? [] : json_decode($output, true, flags: JSON_THROW_ON_ERROR);
}

function versityTemporaryFile(string $contents): string
{
    $path = tempnam(sys_get_temp_dir(), 'resilient-storage-');

    if ($path === false || file_put_contents($path, $contents) === false) {
        throw new RuntimeException('Unable to create an integration-test file.');
    }

    return $path;
}
