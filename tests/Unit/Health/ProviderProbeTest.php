<?php

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Health\FilesystemStorageHealthProbe;
use Ephort\ResilientStorage\Health\HealthProbeResult;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Filesystem\FilesystemManager;

it('keeps legacy result factories unclassified', function (): void {
    expect(HealthProbeResult::unhealthy('HTTP 503')->unavailable)->toBeFalse()
        ->and(ObjectIdentityResult::failure('HTTP 503', true, 5)->unavailable)->toBeFalse()
        ->and(ReplicationResult::failure('HTTP 503', true, 5)->unavailable)->toBeFalse();
});

it('classifies nested probe exceptions without exposing provider messages', function (Throwable $failure, ProviderFailure $cause): void {
    // Arrange
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('put')->once()->andThrow($failure);
    $disk->shouldReceive('delete')->once()->andReturnTrue();
    $filesystems = Mockery::mock(FilesystemManager::class);
    $filesystems->shouldReceive('disk')->once()->andReturn($disk);

    // Act
    $result = (new FilesystemStorageHealthProbe($filesystems))->probe('physical');

    // Assert
    expect($result->healthy)->toBeFalse()
        ->and($result->message)->toBe(RuntimeException::class)
        ->and($result->cause)->toBe($cause)
        ->and($result->unavailable)->toBe($cause === ProviderFailure::Unavailable);
})->with([
    [new RuntimeException('wrapped', 0, new RuntimeException('secret', 503)), ProviderFailure::Unknown],
    [new RuntimeException('wrapped', 0, new class extends RuntimeException
    {
        public function getStatusCode(): int
        {
            return 500;
        }
    }), ProviderFailure::Unavailable],
    [new RuntimeException('connection refused'), ProviderFailure::Unknown],
    [new RuntimeException('wrapped', 503, new RuntimeException('secret', 403)), ProviderFailure::Permanent],
    [new RuntimeException('wrapped', 503, new RuntimeException('secret', 429)), ProviderFailure::Unknown],
    [new RuntimeException('wrapped', 0, new class extends RuntimeException
    {
        public function getStatusCode(): int
        {
            return 429;
        }
    }), ProviderFailure::Throttled],
    [new RuntimeException('wrapped', 503, new class extends RuntimeException
    {
        public function getAwsErrorCode(): string
        {
            return 'BadDigest';
        }
    }), ProviderFailure::Permanent],
]);

it('propagates metadata inspection evidence without exposing custom diagnostics', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.physical' => ['driver' => 's3'],
        'resilient-storage.visibility.backends.physical' => [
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
    $filesystems->shouldReceive('build')->once()->andReturn($disk);
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('inspectObjectIdentity')->once()->andReturn(ObjectIdentityResult::failure(
        message: 'secret',
        retryable: true,
        cause: ProviderFailure::Unavailable,
    ));

    // Act
    $result = (new FilesystemStorageHealthProbe($filesystems, executor: $executor))->probe('physical');

    // Assert
    expect($result->healthy)->toBeFalse()
        ->and($result->message)->not->toContain('secret')
        ->and($result->cause)->toBe(ProviderFailure::Unavailable)
        ->and($result->unavailable)->toBeTrue();
});
