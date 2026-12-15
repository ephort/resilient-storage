<?php

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Health\FilesystemStorageHealthProbe;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Storage;
use Mockery\MockInterface;

it('tests storage capabilities and cleans up its reserved probe object', function (): void {
    // Arrange
    Storage::fake('probe-primary');
    config()->set('resilient-storage.health.probe_prefix', '/.resilient-storage/health/');

    // Act
    $result = app(FilesystemStorageHealthProbe::class)->probe('probe-primary');

    // Assert
    expect($result->healthy)->toBeTrue()
        ->and($result->message)->toBe('Storage capability probe passed.')
        ->and(Storage::disk('probe-primary')->allFiles())->toBe([]);
});

it('rejects probe prefixes outside the reserved internal namespace', function (): void {
    // Arrange
    config()->set('resilient-storage.health.probe_prefix', 'documents/probes');

    // Act / Assert
    expect(fn () => app(FilesystemStorageHealthProbe::class)->probe('probe-primary'))
        ->toThrow(
            InvalidStorageConfigurationException::class,
            'The health probe prefix must be within the reserved [.resilient-storage] namespace.',
        );
});

it('cleans up the reserved probe object when content verification fails', function (): void {
    // Arrange
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('put')->once()->andReturnTrue();
    $disk->shouldReceive('get')->once()->andReturn('unexpected contents');
    $disk->shouldReceive('delete')->once()->andReturnTrue();
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('disk')->once()->with('probe-primary')->andReturn($disk);
    $probe = new FilesystemStorageHealthProbe($filesystems);

    // Act
    $result = $probe->probe('probe-primary');

    // Assert
    expect($result->healthy)->toBeFalse()
        ->and($result->message)->toBe('Storage probe content verification failed.');
});

it('reports disk construction failures as unhealthy observations', function (): void {
    // Arrange
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('disk')->once()->with('missing')->andThrow(new RuntimeException('invalid disk'));

    // Act
    $result = (new FilesystemStorageHealthProbe($filesystems))->probe('missing');

    // Assert
    expect($result->healthy)->toBeFalse()
        ->and($result->message)->toBe(RuntimeException::class);
});

it('omits ACL operations for bucket-policy-managed S3 probes', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.policy-s3' => ['driver' => 's3'],
        'resilient-storage.visibility.backends.policy-s3' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'private',
        ],
    ]);
    $options = [];
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('put')->once()->withArgs(function (string $path, string $contents, array $writtenOptions) use (&$options): bool {
        $options = $writtenOptions;

        return ! array_key_exists('visibility', $writtenOptions);
    })->andReturnTrue();
    $disk->shouldReceive('get')->once()->andReturn('resilient-storage-capability-probe');
    $disk->shouldReceive('delete')->twice()->andReturnTrue();
    $disk->shouldReceive('exists')->once()->andReturnFalse();
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::type('array'))->andReturn($disk);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->withArgs(fn (string $disk, string $path): bool => $disk === 'policy-s3' && str_ends_with($path, '.probe'))
        ->andReturnUsing(function () use (&$options): ObjectIdentityResult {
            return ObjectIdentityResult::found(
                operationUuid: $options['Metadata']['resilient-operation-uuid'],
                generation: 1,
                checksum: $options['Metadata']['resilient-checksum'],
                visibility: $options['Metadata']['resilient-visibility'],
            );
        });

    // Act
    $result = (new FilesystemStorageHealthProbe(
        filesystems: $filesystems,
        visibility: new BackendVisibilityConfiguration,
        executor: $executor,
    ))->probe('policy-s3');

    // Assert
    expect($result->healthy)->toBeTrue();
    expect($options['Metadata']['resilient-visibility'])->toBe('private');
});

it('reports S3 metadata capability loss as unhealthy', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.policy-s3' => ['driver' => 's3'],
        'resilient-storage.visibility.backends.policy-s3' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'private',
        ],
    ]);
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('put')->once()->andReturnTrue();
    $disk->shouldReceive('get')->once()->andReturn('resilient-storage-capability-probe');
    $disk->shouldReceive('delete')->once()->andReturnTrue();
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('build')->once()->with(Mockery::type('array'))->andReturn($disk);
    /** @var ReplicationExecutor&MockInterface $executor */
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')
        ->once()
        ->andReturn(ObjectIdentityResult::found(null, null, null));

    // Act
    $result = (new FilesystemStorageHealthProbe(
        filesystems: $filesystems,
        visibility: new BackendVisibilityConfiguration,
        executor: $executor,
    ))->probe('policy-s3');

    // Assert
    expect($result->healthy)->toBeFalse()
        ->and($result->message)->toBe('Storage probe metadata verification failed.');
});
