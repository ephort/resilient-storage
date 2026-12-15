<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Events\StorageVerificationFailed;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\LogicalDiskMutationLock;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Support\Facades\Event;

beforeEach(function (): void {
    config()->set('filesystems.disks', [
        'documents' => [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'documents-primary' => ['driver' => 'local'],
        'documents-fallback' => ['driver' => 'local'],
    ]);
    config()->set('resilient-storage.locks.store', 'array');

    $this->migratePackageDatabase();
});

it('keeps prefix-scoped verification diagnostic without marking the whole fallback ready', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 13:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $states->initialize(LogicalDiskMapping::fromConfig('documents'));
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->withArgs(fn (string $source, string $target, ReplicationScope $scope): bool => $source === 'documents-primary'
            && $target === 'documents-fallback'
            && $scope->prefix === 'reports/2026')
        ->andReturn(ReplicationResult::success('Backends match.'));
    app()->instance(ReplicationExecutor::class, $executor);

    // Act
    $this->artisan('resilient-storage:verify', [
        'disk' => 'documents',
        '--prefix' => '/reports/2026/',
    ])->expectsOutputToContain('Backends match.')->assertSuccessful();

    // Assert
    $state = $states->current('documents');

    expect($state->fallbackReady)->toBeFalse()
        ->and($state->lastVerifiedEpoch)->toBeNull()
        ->and($state->lastVerifiedAt)->toBeNull();
});

it('marks the fallback ready after successful full verification', function (): void {
    // Arrange
    $now = CarbonImmutable::parse('2026-09-11 13:00:00');
    setStorageTestNow($now);
    $states = app(StorageStateManager::class);
    $states->initialize(LogicalDiskMapping::fromConfig('documents'));
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->withArgs(fn (string $source, string $target, ReplicationScope $scope): bool => $source === 'documents-primary'
            && $target === 'documents-fallback'
            && $scope->prefix === '')
        ->andReturn(ReplicationResult::success('Backends match.'));
    app()->instance(ReplicationExecutor::class, $executor);

    // Act
    $this->artisan('resilient-storage:verify', ['disk' => 'documents'])
        ->expectsOutputToContain('Backends match.')
        ->assertSuccessful();

    // Assert
    $state = $states->current('documents');

    expect($state->fallbackReady)->toBeTrue()
        ->and($state->lastVerifiedEpoch)->toBe($state->epoch)
        ->and($state->lastVerifiedAt?->equalTo($now))->toBeTrue();
});

it('emits a sanitized event when verification fails', function (): void {
    // Arrange
    $states = app(StorageStateManager::class);
    $states->initialize(LogicalDiskMapping::fromConfig('documents'));
    config()->set('filesystems.disks.documents-primary.secret', 'verification-secret');
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturn(ReplicationResult::failure('mismatch verification-secret', retryable: false));
    app()->instance(ReplicationExecutor::class, $executor);
    Event::fake();

    // Act
    $this->artisan('resilient-storage:verify', ['disk' => 'documents'])
        ->expectsOutputToContain('mismatch [redacted]')
        ->doesntExpectOutputToContain('verification-secret')
        ->assertFailed();

    // Assert
    Event::assertDispatched(
        StorageVerificationFailed::class,
        fn (StorageVerificationFailed $event): bool => $event->logicalDisk === 'documents'
            && $event->backendRole === BackendRole::Fallback
            && $event->epoch === 1
            && $event->context['reason'] === 'mismatch [redacted]'
            && $event->context['retryable'] === false
            && $event->context['scope'] === 'full',
    );
});

it('holds the logical mutation lock throughout full readiness verification', function (): void {
    // Arrange
    $states = app(StorageStateManager::class);
    $states->initialize(LogicalDiskMapping::fromConfig('documents'));
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturnUsing(function (): ReplicationResult {
            $repository = app(CacheFactory::class)->store('array');
            $provider = $repository instanceof CacheRepository ? $repository->getStore() : null;

            expect($provider)->toBeInstanceOf(LockProvider::class);

            if (! $provider instanceof LockProvider) {
                throw new RuntimeException('Test cache store does not support locks.');
            }

            expect($provider->lock(LogicalDiskMutationLock::key('documents'), 60)->get())->toBeFalse();

            return ReplicationResult::success('Backends match.');
        });
    app()->instance(ReplicationExecutor::class, $executor);

    // Act
    $this->artisan('resilient-storage:verify', ['disk' => 'documents'])->assertSuccessful();

    // Assert
    expect($states->current('documents')->fallbackReady)->toBeTrue();
});

it('does not record readiness after verification outlives the mutation lock', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.locks.wait_seconds' => 0,
        'resilient-storage.locks.ttl_seconds' => 2,
        'resilient-storage.timeouts.process' => 1,
    ]);
    $states = app(StorageStateManager::class);
    $states->initialize(LogicalDiskMapping::fromConfig('documents'));
    $executor = Mockery::mock(ReplicationExecutor::class);
    $executor->shouldReceive('verifyOneWay')
        ->once()
        ->andReturnUsing(function (): ReplicationResult {
            usleep(2_100_000);
            $repository = app(CacheFactory::class)->store('array');
            $provider = $repository instanceof CacheRepository ? $repository->getStore() : null;

            if (! $provider instanceof LockProvider) {
                throw new RuntimeException('Test cache store does not support locks.');
            }

            expect($provider->lock(LogicalDiskMutationLock::key('documents'), 60)->get())->toBeTrue();

            return ReplicationResult::success('Backends match.');
        });
    app()->instance(ReplicationExecutor::class, $executor);

    // Act
    $execute = fn () => $this->artisan('resilient-storage:verify', ['disk' => 'documents']);

    // Assert
    expect($execute)->toThrow(
        StorageObjectLockTimeoutException::class,
        'Mutation lock ownership was lost for logical disk [documents].',
    );
    expect($states->current('documents')->fallbackReady)->toBeFalse();
});
