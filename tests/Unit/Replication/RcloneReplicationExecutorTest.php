<?php

use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Exceptions\InvalidRcloneConfigurationException;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Replication\RcloneReplicationExecutor;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Process\Exceptions\ProcessTimedOutException;
use Illuminate\Process\PendingProcess;
use Illuminate\Support\Facades\Process;
use Symfony\Component\Process\Exception\ProcessSignaledException;
use Symfony\Component\Process\Exception\ProcessTimedOutException as SymfonyProcessTimedOutException;
use Symfony\Component\Process\Process as SymfonyProcess;

beforeEach(function (): void {
    config()->set('filesystems.disks.source-s3', [
        'driver' => 's3',
        'key' => 'source-access-key',
        'secret' => 'source-secret-key',
        'token' => 'source-session-token',
        'region' => 'eu-central-1',
        'bucket' => 'source-bucket',
        'endpoint' => 'https://source.storage.test',
        'use_path_style_endpoint' => true,
        'root' => 'tenant/source',
    ]);
    config()->set('filesystems.disks.target-s3', [
        'driver' => 's3',
        'key' => 'target-access-key',
        'secret' => 'target-secret-key',
        'region' => 'eu-west-1',
        'bucket' => 'target-bucket',
    ]);
    config()->set('resilient-storage.visibility.backends', [
        'source-s3' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => true,
        ],
        'target-s3' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => true,
        ],
    ]);
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('getVisibility')->zeroOrMoreTimes()->andReturn('public');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->zeroOrMoreTimes()->andReturn($disk);
    app()->instance(FilesystemManager::class, $filesystems);

    Process::fake();
    Process::preventStrayProcesses();
});

it('copies one exact object with metadata and protected remote configuration', function (): void {
    // Arrange
    $path = 'reports/quarter 4; $(touch exploited).pdf';
    $checksum = str_repeat('a', 64);
    $commands = [];
    Process::fake(function (PendingProcess $process) use (&$commands, $checksum) {
        $commands[] = $process->command;

        if ($process->command[1] === 'hashsum') {
            return Process::result(output: "{$checksum}  object\n");
        }

        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([
                'Metadata' => [
                    'customer' => '42',
                    'enabled' => 'true',
                    'archived' => 'false',
                    'resilient-generation' => '12',
                    'resilient-checksum' => $checksum,
                    'resilient-visibility' => 'public',
                ],
                'MimeType' => 'application/pdf',
            ], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        processTimeout: 240,
        processIdleTimeout: 25,
    );
    $identity = new ReplicationIdentity(
        generation: 12,
        checksum: $checksum,
        contentType: 'application/pdf',
        visibility: 'public',
        metadata: ['customer' => '42', 'enabled' => true, 'archived' => false],
    );

    // Act
    $result = $executor->copyObject('source-s3', 'target-s3', $path, $identity);

    // Assert
    expect($result->successful)->toBeTrue()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Copied object generation 12.');

    $temporaryPath = '.resilient-storage/replication/'.hash(
        'sha256',
        'target-s3'."\0".$path."\0".'12'."\0".$checksum,
    );

    Process::assertRan(function (PendingProcess $process) use ($path, $temporaryPath): bool {
        if ($process->command[1] !== 'copyto' || $process->command[2] !== "source:source-bucket/tenant/source/{$path}") {
            return false;
        }

        expect($process->command)->toBe([
            'rclone',
            'copyto',
            "source:source-bucket/tenant/source/{$path}",
            "target:target-bucket/{$temporaryPath}",
            '--metadata',
            '--ignore-times',
            '--s3-acl',
            'private',
            '--metadata-set',
            'customer=42',
            '--metadata-set',
            'enabled=true',
            '--metadata-set',
            'archived=false',
            '--metadata-set',
            'resilient-generation=12',
            '--metadata-set',
            'resilient-checksum='.str_repeat('a', 64),
            '--metadata-set',
            'resilient-visibility=public',
            '--metadata-set',
            'content-type=application/pdf',
            '--stats',
            '12s',
            '--stats-one-line',
            '--stats-log-level',
            'NOTICE',
            '--use-json-log',
        ])->and($process->command[2])->toContain('; $(touch exploited)')
            ->and($process->timeout)->toBe(240)
            ->and($process->idleTimeout)->toBe(25)
            ->and($process->environment)->toMatchArray([
                'RCLONE_CONFIG_SOURCE_TYPE' => 's3',
                'RCLONE_CONFIG_SOURCE_PROVIDER' => 'Other',
                'RCLONE_CONFIG_SOURCE_ACCESS_KEY_ID' => 'source-access-key',
                'RCLONE_CONFIG_SOURCE_SECRET_ACCESS_KEY' => 'source-secret-key',
                'RCLONE_CONFIG_SOURCE_SESSION_TOKEN' => 'source-session-token',
                'RCLONE_CONFIG_SOURCE_REGION' => 'eu-central-1',
                'RCLONE_CONFIG_SOURCE_NO_CHECK_BUCKET' => 'true',
                'RCLONE_CONFIG_SOURCE_ENDPOINT' => 'https://source.storage.test',
                'RCLONE_CONFIG_SOURCE_FORCE_PATH_STYLE' => 'true',
                'RCLONE_CONFIG_TARGET_TYPE' => 's3',
                'RCLONE_CONFIG_TARGET_PROVIDER' => 'AWS',
                'RCLONE_CONFIG_TARGET_ACCESS_KEY_ID' => 'target-access-key',
                'RCLONE_CONFIG_TARGET_SECRET_ACCESS_KEY' => 'target-secret-key',
                'RCLONE_CONFIG_TARGET_REGION' => 'eu-west-1',
                'RCLONE_CONFIG_TARGET_NO_CHECK_BUCKET' => 'true',
            ]);

        $arguments = implode(' ', $process->command);

        expect($arguments)->not->toContain('source-access-key')
            ->not->toContain('source-secret-key')
            ->not->toContain('target-access-key')
            ->not->toContain('target-secret-key');

        return true;
    });

    expect(array_column($commands, 1))->toBe([
        'deletefile',
        'hashsum',
        'copyto',
        'hashsum',
        'copyto',
        'hashsum',
        'lsjson',
        'deletefile',
    ])->and($commands[0][2])->toBe("target:target-bucket/{$temporaryPath}")
        ->and($commands[1][3])->toBe("source:source-bucket/tenant/source/{$path}")
        ->and($commands[3][3])->toBe("target:target-bucket/{$temporaryPath}")
        ->and($commands[4][2])->toBe("target:target-bucket/{$temporaryPath}")
        ->and($commands[4][3])->toBe("target:target-bucket/{$path}")
        ->and($commands[5][3])->toBe("target:target-bucket/{$path}")
        ->and($commands[6][2])->toBe("target:target-bucket/{$path}")
        ->and($commands[7][2])->toBe("target:target-bucket/{$temporaryPath}");
});

it('fails copy completion when final object attributes differ', function (): void {
    // Arrange
    $checksum = str_repeat('a', 64);
    Process::fake(function (PendingProcess $process) use ($checksum) {
        if ($process->command[1] === 'hashsum') {
            return Process::result(output: "{$checksum}  object\n");
        }

        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([
                'MimeType' => 'text/plain',
                'Metadata' => [
                    'customer' => 'lost',
                    'resilient-generation' => '12',
                    'resilient-checksum' => $checksum,
                    'resilient-visibility' => 'private',
                ],
            ], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);
    $identity = new ReplicationIdentity(
        generation: 12,
        checksum: $checksum,
        contentType: 'application/pdf',
        visibility: 'public',
        metadata: ['customer' => '42'],
    );

    // Act
    $result = $executor->copyObject('source-s3', 'target-s3', 'report.pdf', $identity);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Final target identity verification failed.');
});

it('fails copy completion when the applied target ACL differs', function (): void {
    // Arrange
    $checksum = str_repeat('a', 64);
    Process::fake(function (PendingProcess $process) use ($checksum) {
        if ($process->command[1] === 'hashsum') {
            return Process::result(output: "{$checksum}  object\n");
        }

        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([
                'Metadata' => [
                    'resilient-generation' => '12',
                    'resilient-checksum' => $checksum,
                    'resilient-visibility' => 'public',
                ],
            ], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    $target = Mockery::mock(FilesystemAdapter::class);
    $target->shouldReceive('getVisibility')->once()->with('document.txt')->andReturn('private');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'target-bucket'))->andReturn($target);
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        filesystems: $filesystems,
    );

    // Act
    $result = $executor->copyObject(
        sourceDisk: 'source-s3',
        targetDisk: 'target-s3',
        path: 'document.txt',
        expectedIdentity: new ReplicationIdentity(12, $checksum, visibility: 'public'),
    );

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Final target identity verification failed.');
});

it('uses only deletefile and check one-way for delete and verification', function (): void {
    // Arrange
    $commands = [];
    Process::fake(function (PendingProcess $process) use (&$commands) {
        $commands[] = $process->command;

        if ($process->command[1] !== 'lsjson') {
            return Process::result();
        }

        return in_array('--stat', $process->command, true)
            ? Process::result(output: json_encode([
                'Metadata' => ['resilient-generation' => '8'],
            ], JSON_THROW_ON_ERROR))
            : Process::result(output: '[]');
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory, 90, 15);

    // Act
    $delete = $executor->deleteObject('target-s3', 'archive/a file.txt', 8);
    $verify = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope('archive/2026'));

    // Assert
    expect($delete->successful)->toBeTrue()
        ->and($delete->message)->toBe('Deleted object generation 8.')
        ->and($verify->successful)->toBeTrue();

    expect($commands)->toBe([
        [
            'rclone', 'lsjson', 'target:target-bucket/archive/a file.txt', '--stat', '--files-only', '--metadata', '--no-modtime',
            '--stats', '7s', '--stats-one-line', '--stats-log-level', 'NOTICE', '--use-json-log',
        ],
        [
            'rclone', 'deletefile', 'target:target-bucket/archive/a file.txt',
            '--stats', '7s', '--stats-one-line', '--stats-log-level', 'NOTICE', '--use-json-log',
        ],
        [
            'rclone',
            'check',
            'source:source-bucket/tenant/source/archive/2026',
            'target:target-bucket/archive/2026',
            '--download',
            '--stats',
            '7s',
            '--stats-one-line',
            '--stats-log-level',
            'NOTICE',
            '--use-json-log',
        ],
        [
            'rclone', 'lsjson', 'source:source-bucket/tenant/source/archive/2026',
            '--recursive', '--files-only', '--metadata', '--no-modtime',
            '--stats', '7s', '--stats-one-line', '--stats-log-level', 'NOTICE', '--use-json-log',
        ],
        [
            'rclone', 'lsjson', 'target:target-bucket/archive/2026',
            '--recursive', '--files-only', '--metadata', '--no-modtime',
            '--stats', '7s', '--stats-one-line', '--stats-log-level', 'NOTICE', '--use-json-log',
        ],
    ]);
});

it('fails verification when object metadata differs', function (): void {
    // Arrange
    $listing = 0;
    Process::fake(function (PendingProcess $process) use (&$listing) {
        if ($process->command[1] !== 'lsjson') {
            return Process::result();
        }

        $listing++;

        return Process::result(output: json_encode([[
            'Path' => 'document.txt',
            'Size' => 7,
            'MimeType' => 'text/plain',
            'Metadata' => [
                'customer' => $listing === 1 ? '42' : '43',
                'resilient-visibility' => 'public',
            ],
        ]], JSON_THROW_ON_ERROR));
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('One-way metadata verification found a mismatch.');
});

it('fails verification when ACL-managed object visibility differs', function (): void {
    // Arrange
    Process::fake(function (PendingProcess $process) {
        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([[
                'Path' => 'document.txt',
                'Size' => 7,
                'MimeType' => 'text/plain',
                'Metadata' => ['resilient-visibility' => 'public'],
            ]], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    $source = Mockery::mock(FilesystemAdapter::class);
    $source->shouldReceive('getVisibility')->once()->with('document.txt')->andReturn('public');
    $target = Mockery::mock(FilesystemAdapter::class);
    $target->shouldReceive('getVisibility')->once()->with('document.txt')->andReturn('private');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'source-bucket'))->andReturn($source);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'target-bucket'))->andReturn($target);
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        filesystems: $filesystems,
    );

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Object visibility does not match its durable intent.');
});

it('verifies matching effective visibility across mixed visibility strategies', function (): void {
    // Arrange
    config()->set('resilient-storage.visibility.backends.target-s3', [
        'strategy' => 'bucket-policy-managed',
        'object_acl_supported' => false,
        'visibility' => 'public',
    ]);
    Process::fake(function (PendingProcess $process) {
        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([[
                'Path' => 'document.txt',
                'Size' => 7,
                'MimeType' => 'text/plain',
                'Metadata' => ['resilient-visibility' => 'public'],
            ]], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    $source = Mockery::mock(FilesystemAdapter::class);
    $source->shouldReceive('getVisibility')->once()->with('document.txt')->andReturn('public');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'source-bucket'))->andReturn($source);
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        filesystems: $filesystems,
    );

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeTrue();
});

it('rejects bucket-policy visibility that conflicts with durable intent', function (): void {
    // Arrange
    config()->set('resilient-storage.visibility.backends.target-s3', [
        'strategy' => 'bucket-policy-managed',
        'object_acl_supported' => false,
        'visibility' => 'public',
    ]);
    $listing = 0;
    Process::fake(function (PendingProcess $process) use (&$listing) {
        if ($process->command[1] !== 'lsjson') {
            return Process::result();
        }

        $listing++;

        return Process::result(output: json_encode([[
            'Path' => 'document.txt',
            'Size' => 7,
            'Metadata' => ['resilient-visibility' => $listing === 1 ? 'public' : 'private'],
        ]], JSON_THROW_ON_ERROR));
    });
    $source = Mockery::mock(FilesystemAdapter::class);
    $source->shouldReceive('getVisibility')->once()->with('document.txt')->andReturn('public');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'source-bucket'))->andReturn($source);
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        filesystems: $filesystems,
    );

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Object visibility does not match its durable intent.');
});

it('stops multi-object ACL verification at the shared executor deadline', function (): void {
    // Arrange
    Process::fake(function (PendingProcess $process) {
        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([
                ['Path' => 'first.txt', 'Size' => 1, 'Metadata' => []],
                ['Path' => 'second.txt', 'Size' => 1, 'Metadata' => []],
            ], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('getVisibility')->once()->with('first.txt')->andReturn('private');
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::on(fn (array $configuration): bool => $configuration['bucket'] === 'source-bucket'))->andReturn($disk);
    $times = [100.0, 100.0, 100.0, 100.0, 102.0];
    $executor = new RcloneReplicationExecutor(
        configurationFactory: new RcloneConfigurationFactory,
        processTimeout: 1,
        filesystems: $filesystems,
        clock: static function () use (&$times): float {
            return array_shift($times) ?? 102.0;
        },
    );

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeTrue()
        ->and($result->message)->toBe('Object ACL visibility verification timed out; the operation can be retried.');
});

it('fails full verification when the target contains an extra object', function (): void {
    // Arrange
    $listing = 0;
    Process::fake(function (PendingProcess $process) use (&$listing) {
        if ($process->command[1] !== 'lsjson') {
            return Process::result();
        }

        $listing++;

        return Process::result(output: $listing === 1 ? '[]' : json_encode([[
            'Path' => 'extra.txt',
            'Size' => 5,
            'Metadata' => [],
        ]], JSON_THROW_ON_ERROR));
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('One-way metadata verification found a mismatch.');
});

it('does not replace the target when source bytes do not match the durable checksum', function (): void {
    // Arrange
    Process::fake([
        '*deletefile*' => Process::result(),
        '*hashsum*' => Process::result(output: str_repeat('b', 64)."  object\n"),
    ]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->copyObject(
        'source-s3',
        'target-s3',
        'document.txt',
        new ReplicationIdentity(4, str_repeat('a', 64)),
    );

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->affectedBackend)->toBe('source-s3')
        ->and($result->message)->toBe('Source object does not match the expected checksum.');
    Process::assertRanTimes(fn (PendingProcess $process): bool => $process->command[1] === 'hashsum', 1);
    Process::assertDidntRun(fn (PendingProcess $process): bool => $process->command[1] === 'copyto');
});

it('fails copy completion when the promoted final object is corrupted', function (): void {
    // Arrange
    $checksum = str_repeat('a', 64);
    $hashes = 0;
    Process::fake(function (PendingProcess $process) use (&$hashes, $checksum) {
        if ($process->command[1] === 'hashsum') {
            $hashes++;

            return Process::result(output: ($hashes === 3 ? str_repeat('b', 64) : $checksum)."  object\n");
        }

        return Process::result();
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->copyObject(
        'source-s3',
        'target-s3',
        'corrupted-final.txt',
        new ReplicationIdentity(4, $checksum),
    );

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Final target object does not match the expected checksum.');
});

it('treats an already absent delete target as an idempotent success', function (): void {
    // Arrange
    Process::fake([
        '*' => Process::result(errorOutput: 'object not found', exitCode: 3),
    ]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('target-s3', 'already-deleted.txt', 9);

    // Assert
    expect($result->successful)->toBeTrue()
        ->and($result->message)->toBe('Object generation 9 was already absent.');
});

it('does not delete a target object from a newer generation', function (): void {
    // Arrange
    Process::fake(fn (PendingProcess $process) => $process->command[1] === 'lsjson'
        ? Process::result(output: json_encode([
            'Metadata' => ['resilient-generation' => '10'],
        ], JSON_THROW_ON_ERROR))
        : Process::result());
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('target-s3', 'newer.txt', 9);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toBe('Target object generation does not match the pending delete.');
    Process::assertDidntRun(fn (PendingProcess $process): bool => $process->command[1] === 'deletefile');
});

it('recognizes the file-only null stat response as an absent object', function (): void {
    // Arrange: without --files-only, real rclone returns a directory placeholder.
    Process::fake(fn (PendingProcess $process) => Process::result(
        output: in_array('--files-only', $process->command, true)
            ? 'null'
            : '{"IsDir":true,"MimeType":"inode/directory","Size":-1}',
    ));
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $identity = $executor->inspectObjectIdentity('target-s3', 'missing.txt');
    $deleted = $executor->deleteObject('target-s3', 'missing.txt', 9);

    // Assert
    expect($identity->successful)->toBeTrue()
        ->and($identity->exists)->toBeFalse()
        ->and($deleted->successful)->toBeTrue()
        ->and($deleted->message)->toBe('Object generation 9 was already absent.');
    Process::assertDidntRun(fn (PendingProcess $process): bool => $process->command[1] === 'deletefile');
});

it('does not delete an existing untagged object', function (): void {
    // Arrange
    Process::fake(['*' => Process::result(output: '{"IsDir":false,"MimeType":"text/plain"}')]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $identity = $executor->inspectObjectIdentity('target-s3', 'untagged.txt');
    $deleted = $executor->deleteObject('target-s3', 'untagged.txt', 9);

    // Assert
    expect($identity->successful)->toBeTrue()
        ->and($identity->exists)->toBeTrue()
        ->and($identity->generation)->toBeNull()
        ->and($deleted->successful)->toBeFalse()
        ->and($deleted->retryable)->toBeFalse();
    Process::assertDidntRun(fn (PendingProcess $process): bool => $process->command[1] === 'deletefile');
});

it('does not treat invalid stat output as an absent object', function (string $output): void {
    // Arrange
    Process::fake(['*' => Process::result(output: $output)]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $identity = $executor->inspectObjectIdentity('target-s3', 'document.txt');
    $deleted = $executor->deleteObject('target-s3', 'document.txt', 9);

    // Assert
    expect($identity->successful)->toBeFalse()
        ->and($deleted->successful)->toBeFalse();
    Process::assertDidntRun(fn (PendingProcess $process): bool => $process->command[1] === 'deletefile');
})->with(['', '{invalid', 'false', '"null"']);

it('preserves identity process failures instead of interpreting them as absence', function (string $error, bool $retryable): void {
    // Arrange
    Process::fake(['*' => Process::result(errorOutput: $error, exitCode: 5)]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $identity = $executor->inspectObjectIdentity('target-s3', 'document.txt');

    // Assert
    expect($identity->successful)->toBeFalse()
        ->and($identity->retryable)->toBe($retryable);
})->with([
    'authentication' => ['AccessDenied: Access Denied', false],
    'transport' => ['connection reset by peer', true],
]);

it('returns sanitized permanent authentication failures', function (): void {
    // Arrange
    Process::fake([
        '*' => Process::result(
            errorOutput: 'SignatureDoesNotMatch: secret=source-secret-key password=hunter2',
            exitCode: 2,
        ),
    ]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('source-s3', 'document.txt', 2);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->exitCode)->toBe(2)
        ->and($result->message)->toContain('SignatureDoesNotMatch')
        ->and($result->message)->not->toContain('source-secret-key')
        ->and($result->message)->not->toContain('hunter2');
});

it('distinguishes provider evidence from bounded inspection failures', function (string $error, int $exit, ProviderFailure $cause, bool $retryable): void {
    // Arrange
    Process::fake(['*' => Process::result(errorOutput: $error, exitCode: $exit)]);
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $identity = $executor->inspectObjectIdentity('target-s3', 'document.txt');
    $delete = $executor->deleteObject('target-s3', 'document.txt', 1);

    // Assert
    foreach ([$identity, $delete] as $result) {
        expect($result->successful)->toBeFalse()
            ->and($result->cause)->toBe($cause)
            ->and($result->retryable)->toBe($retryable)
            ->and($result->unavailable)->toBe($cause === ProviderFailure::Unavailable);
    }
    expect($delete->unavailableBackend)->toBe($delete->unavailable ? 'target-s3' : null);
})->with([
    ['operation error S3: StatusCode: 503', 2, ProviderFailure::Unavailable, true],
    ['dial tcp 127.0.0.1:9000: connect: connection refused', 2, ProviderFailure::Unavailable, true],
    ['connection reset by peer', 5, ProviderFailure::Unavailable, true],
    ['StatusCode: 503, api error SlowDown', 5, ProviderFailure::Throttled, true],
    ['HTTP 429', 5, ProviderFailure::Throttled, true],
    ['StatusCode: 503, AccessDenied: object not found', 4, ProviderFailure::Permanent, false],
    ['StatusCode: 503, NoSuchBucket', 5, ProviderFailure::Permanent, false],
    ['HTTP 503: quota exceeded', 5, ProviderFailure::Permanent, false],
    ['HTTP 503: checksum mismatch', 5, ProviderFailure::Permanent, false],
    ['permission denied: connection reset by peer', 5, ProviderFailure::Permanent, false],
    ['reports/503/timeout', 5, ProviderFailure::Unknown, true],
    ['reports/HTTP 503.txt', 5, ProviderFailure::Unknown, true],
    ['HTTP 503', 143, ProviderFailure::Unknown, true],
    ['object not found', 5, ProviderFailure::Unknown, true],
    ['', 5, ProviderFailure::Unknown, true],
]);

it('does not classify a key as provider evidence', function (string $key): void {
    // Arrange
    $log = json_encode(['object' => $key, 'msg' => 'unclassified failure'])."\nERROR : {$key}: unclassified failure";
    Process::fake(['*' => Process::result(errorOutput: $log, exitCode: 5)]);
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->inspectObjectIdentity('target-s3', $key);

    // Assert
    expect($result->cause)->toBe(ProviderFailure::Unknown);
})->with(['reports/HTTP 503', 'reports/AccessDenied']);

it('preserves actual provider fields that match an object basename', function (): void {
    // Arrange
    Process::fake(['*' => Process::result(errorOutput: 'operation error S3: StatusCode: 503', exitCode: 5)]);
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->inspectObjectIdentity('target-s3', 'reports/StatusCode');

    // Assert
    expect($result->cause)->toBe(ProviderFailure::Unavailable);
});

it('attributes copy outages only to a known physical endpoint', function (string $command, ?string $backend): void {
    // Arrange
    $checksum = str_repeat('a', 64);
    Process::fake(fn (PendingProcess $process) => $process->command[1] === $command
        ? Process::result(errorOutput: 'StatusCode: 502', exitCode: 5)
        : Process::result(output: "{$checksum}  object\n"));
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->copyObject('target-s3', 'source-s3', 'document.txt', new ReplicationIdentity(1, $checksum));

    // Assert
    expect($result->unavailable)->toBeTrue()
        ->and($result->unavailableBackend)->toBe($backend)
        ->and($result->exitCode)->toBe(5);
})->with([
    ['deletefile', 'source-s3'],
    ['hashsum', 'target-s3'],
    ['copyto', null],
    ['lsjson', 'source-s3'],
]);

it('keeps a signaled child chargeable', function (): void {
    // Arrange
    $process = Mockery::mock(SymfonyProcess::class);
    $process->shouldReceive('getTermSignal')->andReturn(15);
    Process::fake(fn () => new ProcessSignaledException($process));
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('source-s3', 'document.txt', 1);

    // Assert
    expect($result->retryable)->toBeTrue()
        ->and($result->unavailable)->toBeFalse()
        ->and($result->cause)->toBe(ProviderFailure::Signaled);
});

it('redacts a zero-valued credential from process diagnostics', function (): void {
    // Arrange
    config()->set('filesystems.disks.source-s3.key', '0');
    Process::fake([
        '*' => Process::result(errorOutput: 'opaque credential 0 appeared', exitCode: 5),
    ]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('source-s3', 'document.txt', 2);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->message)->toBe('opaque credential [redacted] appeared');
});

it('returns retryable temporary failures', function (): void {
    // Arrange
    Process::fake([
        '*' => Process::result(errorOutput: 'connection reset by peer', exitCode: 5),
    ]);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeTrue()
        ->and($result->message)->toBe('connection reset by peer')
        ->and($result->exitCode)->toBe(5);
});

it('returns retryable process timeouts without exposing process details', function (): void {
    // Arrange
    $symfonyProcess = new SymfonyProcess(['rclone']);
    $symfonyProcess->setTimeout(1);
    $timeout = new ProcessTimedOutException(
        new SymfonyProcessTimedOutException($symfonyProcess, SymfonyProcessTimedOutException::TYPE_GENERAL),
        Process::result(),
    );
    Process::fake(fn (): ProcessTimedOutException => $timeout);
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory, 1, 1);

    // Act
    $result = $executor->deleteObject('target-s3', 'document.txt', 3);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeTrue()
        ->and($result->exitCode)->toBeNull()
        ->and($result->unavailable)->toBeFalse()
        ->and($result->cause)->toBe(ProviderFailure::LocalTimeout)
        ->and($result->message)->toBe('Rclone timed out; the operation can be retried.');
});

it('does not classify generic process configuration exceptions as signal interruptions', function (): void {
    // Arrange: matching message text must not replace typed classification.
    Process::fake(fn () => new RuntimeException('signal configuration failed: secret=source-secret-key'));
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->verifyOneWay('source-s3', 'target-s3', new ReplicationScope);

    // Assert
    expect($result->successful)->toBeFalse()
        ->and($result->retryable)->toBeFalse()
        ->and($result->message)->toContain('signal configuration failed')
        ->and($result->message)->not->toContain('source-secret-key')
        ->and($result->exitCode)->toBeNull();
});

it('rejects missing non-s3 and incomplete physical disk configurations', function (string $disk, ?array $configuration, string $message): void {
    // Arrange
    config()->set("filesystems.disks.{$disk}", $configuration);
    $factory = new RcloneConfigurationFactory;

    // Act / Assert
    expect(fn () => $factory->forDisk($disk, 'source'))
        ->toThrow(InvalidRcloneConfigurationException::class, $message);

    Process::assertNothingRan();
})->with([
    'missing disk' => ['missing', null, 'Rclone disk [missing] is not configured.'],
    'unsupported driver' => ['local-disk', ['driver' => 'local', 'bucket' => 'files'], 'Rclone disk [local-disk] must use the S3 driver.'],
    'missing bucket' => ['no-bucket', ['driver' => 's3'], 'Rclone disk [no-bucket] requires a non-empty bucket.'],
    'incomplete credentials' => ['no-secret', ['driver' => 's3', 'bucket' => 'files', 'key' => 'key'], 'Rclone disk [no-secret] must configure both key and secret.'],
]);

it('uses the provider credential chain when explicit credentials are absent', function (): void {
    // Arrange
    config()->set('filesystems.disks.iam-s3', [
        'driver' => 's3',
        'bucket' => 'iam-bucket',
        'region' => 'us-east-2',
    ]);
    config()->set('resilient-storage.visibility.backends.iam-s3', [
        'strategy' => 'acl-managed',
        'object_acl_supported' => true,
    ]);
    Process::fake(fn (PendingProcess $process) => $process->command[1] === 'lsjson'
        ? Process::result(output: json_encode([
            'Metadata' => ['resilient-generation' => '1'],
        ], JSON_THROW_ON_ERROR))
        : Process::result());
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->deleteObject('iam-s3', 'document.txt', 1);

    // Assert
    expect($result->successful)->toBeTrue();

    Process::assertRan(function (PendingProcess $process): bool {
        expect($process->environment)->toMatchArray([
            'RCLONE_CONFIG_TARGET_PROVIDER' => 'AWS',
            'RCLONE_CONFIG_TARGET_ENV_AUTH' => 'true',
        ])->and($process->environment)->not->toHaveKey('RCLONE_CONFIG_TARGET_ACCESS_KEY_ID')
            ->not->toHaveKey('RCLONE_CONFIG_TARGET_SECRET_ACCESS_KEY');

        return true;
    });
});

it('omits object ACL operations for bucket-policy-managed backends', function (): void {
    // Arrange
    config()->set('resilient-storage.visibility.backends.target-s3', [
        'strategy' => 'bucket-policy-managed',
        'object_acl_supported' => false,
        'visibility' => 'public',
    ]);
    $checksum = str_repeat('d', 64);
    Process::fake(function (PendingProcess $process) use ($checksum) {
        if ($process->command[1] === 'hashsum') {
            return Process::result(output: "{$checksum}  object\n");
        }

        return $process->command[1] === 'lsjson'
            ? Process::result(output: json_encode([
                'Metadata' => [
                    'resilient-generation' => '1',
                    'resilient-checksum' => $checksum,
                    'resilient-visibility' => 'public',
                ],
            ], JSON_THROW_ON_ERROR))
            : Process::result();
    });
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $result = $executor->copyObject(
        'source-s3',
        'target-s3',
        'public/file.txt',
        new ReplicationIdentity(1, $checksum, visibility: 'public'),
    );

    // Assert
    expect($result->successful)->toBeTrue();
    Process::assertRan(function (PendingProcess $process): bool {
        if ($process->command[1] === 'copyto') {
            expect($process->command)->not->toContain('--s3-acl');
        }

        return true;
    });
});

it('inspects durable object identity metadata and reports missing objects', function (): void {
    // Arrange
    $checksum = str_repeat('e', 64);
    Process::fake(fn (PendingProcess $process) => str_contains($process->command[2], 'existing.txt')
        ? Process::result(output: json_encode([
            'Path' => 'existing.txt',
            'Metadata' => [
                'resilient-operation-uuid' => 'operation-uuid',
                'resilient-generation' => '9',
                'resilient-checksum' => $checksum,
            ],
        ], JSON_THROW_ON_ERROR))
        : Process::result(errorOutput: 'object not found', exitCode: 3));
    Process::preventStrayProcesses();
    $executor = new RcloneReplicationExecutor(new RcloneConfigurationFactory);

    // Act
    $existing = $executor->inspectObjectIdentity('source-s3', 'existing.txt');
    $missing = $executor->inspectObjectIdentity('source-s3', 'missing.txt');

    // Assert
    expect($existing)->toEqual(ObjectIdentityResult::found(
        operationUuid: 'operation-uuid',
        generation: 9,
        checksum: $checksum,
        metadata: [
            'resilient-checksum' => $checksum,
            'resilient-generation' => '9',
            'resilient-operation-uuid' => 'operation-uuid',
        ],
    ))
        ->and($existing->matches('operation-uuid', 9, $checksum))->toBeTrue()
        ->and($missing)->toEqual(ObjectIdentityResult::absent());
});

it('requires explicit object ACL capability for ACL-managed backends', function (): void {
    // Arrange
    config()->set('resilient-storage.visibility.backends.target-s3', [
        'strategy' => 'acl-managed',
        'object_acl_supported' => false,
    ]);

    // Act / Assert
    expect(fn () => (new RcloneConfigurationFactory)->forDisk('target-s3', 'target'))
        ->toThrow(
            InvalidStorageConfigurationException::class,
            'ACL-managed visibility requires explicit object ACL support for physical disk [target-s3].',
        );
});

it('requires a fixed visibility for bucket-policy-managed backends', function (): void {
    // Arrange
    config()->set('resilient-storage.visibility.backends.target-s3', [
        'strategy' => 'bucket-policy-managed',
        'object_acl_supported' => false,
    ]);

    // Act / Assert
    expect(fn () => (new RcloneConfigurationFactory)->forDisk('target-s3', 'target'))
        ->toThrow(
            InvalidStorageConfigurationException::class,
            'Bucket-policy-managed physical disk [target-s3] requires a public or private visibility.',
        );
});

it('rejects invalid timeout and remote-name configuration', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.locks.wait_seconds' => 5,
        'resilient-storage.timeouts.job' => 30,
    ]);

    // Act / Assert
    expect(fn () => new RcloneReplicationExecutor(new RcloneConfigurationFactory, 0, 1))
        ->toThrow(InvalidRcloneConfigurationException::class, 'Rclone process and idle timeouts must be at least one second.')
        ->and(fn () => new RcloneReplicationExecutor(new RcloneConfigurationFactory, 25, 1))
        ->toThrow(InvalidRcloneConfigurationException::class, 'Rclone process timeout, object lock wait, and standby request timeout must be shorter than the queue job timeout.')
        ->and(fn () => (new RcloneConfigurationFactory)->forDisk('source-s3', 'source-name'))
        ->toThrow(InvalidRcloneConfigurationException::class, 'Invalid rclone remote name [source-name].');

    Process::assertNothingRan();
});

it('rejects a verification probe prefix outside the fixed internal namespace', function (): void {
    // Arrange
    config()->set('resilient-storage.health.probe_prefix', 'documents/probes');
    Process::fake();
    Process::preventStrayProcesses();

    // Act / Assert
    expect(fn () => (new RcloneReplicationExecutor(new RcloneConfigurationFactory))
        ->verifyOneWay('source-s3', 'target-s3', new ReplicationScope))
        ->toThrow(
            InvalidStorageConfigurationException::class,
            'The health probe prefix must be within the reserved [.resilient-storage] namespace.',
        );

    Process::assertNothingRan();
});
