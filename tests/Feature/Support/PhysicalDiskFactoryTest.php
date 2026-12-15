<?php

use Ephort\ResilientStorage\Enums\VisibilityStrategy;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Support\BackendVisibilityConfiguration;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;

it('builds isolated bounded S3 adapters from ordinary named disks without mutating them', function (): void {
    // Arrange
    $original = [
        'driver' => 's3',
        'bucket' => 'existing-bucket',
        'region' => 'us-east-1',
        'key' => 'example-key',
        'secret' => 'example-secret',
        'root' => 'tenant',
        'throw' => false,
        'retries' => 3,
        'visibility' => 'public',
        'http' => ['timeout' => 60, 'connect_timeout' => 30, 'verify' => '/example/ca.pem'],
        'options' => ['ACL' => 'public-read', 'ContentType' => 'image/jpeg'],
    ];
    config()->set('filesystems.disks.existing-s3', $original);
    $built = Mockery::mock(FilesystemAdapter::class);
    $named = Mockery::mock(FilesystemAdapter::class);
    $manager = Mockery::mock(FilesystemManager::class);
    $manager->shouldReceive('disk')->twice()->with('existing-s3')->andReturn($named);
    $manager->shouldReceive('build')->once()->with(Mockery::on(function (array $configuration) use ($original): bool {
        expect($configuration['throw'])->toBeTrue()
            ->and($configuration['retries'])->toBe(0)
            ->and($configuration['http'])->toBe(['timeout' => 5, 'connect_timeout' => 5, 'verify' => '/example/ca.pem'])
            ->and($configuration)->not->toHaveKey('visibility')
            ->and($configuration['options'])->toBe(['ContentType' => 'image/jpeg'])
            ->and($configuration['secret'])->toBe($original['secret'])
            ->and($configuration['root'])->toBe('tenant');

        return true;
    }))->andReturn($built);
    $before = $manager->disk('existing-s3');

    // Act
    $disk = (new PhysicalDiskFactory($manager))->disk('existing-s3');

    // Assert
    expect($disk)->toBe($built)
        ->and($manager->disk('existing-s3'))->toBe($before)
        ->and(config('filesystems.disks.existing-s3'))->toBe($original);
});

it('rejects physical disk wrappers before initialization, adapter access or replication', function (string $option, mixed $value): void {
    // Arrange
    config()->set([
        'filesystems.disks.photos' => ['driver' => 'resilient', 'preferred' => 'primary', 'fallback' => 'standby'],
        'filesystems.disks.primary' => ['driver' => 's3', 'bucket' => 'primary'],
        'filesystems.disks.standby' => ['driver' => 's3', 'bucket' => 'standby', $option => $value],
    ]);
    $manager = Mockery::mock(FilesystemManager::class);
    $manager->shouldNotReceive('build');

    // Act
    $mapping = fn () => LogicalDiskMapping::fromConfig('photos');
    $adapter = fn () => (new PhysicalDiskFactory($manager))->disk('standby');
    $remote = fn () => (new RcloneConfigurationFactory)->forDisk('standby', 'target');

    // Assert
    foreach ([$mapping, $adapter, $remote] as $resolve) {
        expect($resolve)->toThrow(InvalidStorageConfigurationException::class, "[$option]");
    }
})->with([['prefix', 'tenant/'], ['read-only', true]]);

it('supplies the standard private S3 policy without per-backend configuration', function (): void {
    // Arrange
    config()->set('filesystems.disks.private-s3', ['driver' => 's3']);
    $visibility = new BackendVisibilityConfiguration;

    // Act / Assert
    expect($visibility->forDisk('private-s3'))->toBe(VisibilityStrategy::BucketPolicyManaged)
        ->and($visibility->bucketPolicyVisibility('private-s3'))->toBe('private')
        ->and(config('resilient-storage.visibility.backends'))->toBe([]);
});

it('keeps explicit ACL and public policy declarations authoritative', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.acl-s3' => ['driver' => 's3', 'options' => ['ACL' => 'public-read']],
        'filesystems.disks.public-s3' => ['driver' => 's3'],
        'resilient-storage.visibility.backends.acl-s3' => ['strategy' => 'acl-managed', 'object_acl_supported' => true],
        'resilient-storage.visibility.backends.public-s3' => ['strategy' => 'bucket-policy-managed', 'visibility' => 'public'],
    ]);
    $visibility = new BackendVisibilityConfiguration;
    $factory = app(PhysicalDiskFactory::class);

    // Act / Assert
    expect($visibility->forDisk('acl-s3'))->toBe(VisibilityStrategy::AclManaged)
        ->and($factory->configuration('acl-s3')['options']['ACL'])->toBe('public-read')
        ->and($visibility->bucketPolicyVisibility('public-s3'))->toBe('public');
});

it('does not replace invalid explicit profiles with the private default', function (mixed $profile): void {
    // Arrange
    config()->set([
        'filesystems.disks.invalid-s3' => ['driver' => 's3'],
        'resilient-storage.visibility.backends.invalid-s3' => $profile,
    ]);

    // Act / Assert
    expect(fn () => (new BackendVisibilityConfiguration)->forDisk('invalid-s3'))
        ->toThrow(InvalidStorageConfigurationException::class);
})->with([null, false, 'private', [[]], [['strategy' => 'unknown']]]);
