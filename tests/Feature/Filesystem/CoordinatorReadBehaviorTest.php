<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Events\StorageAuthenticationFailed;
use Ephort\ResilientStorage\Events\StorageFailedOver;
use Ephort\ResilientStorage\Exceptions\NoStorageBackendAvailableException;
use Ephort\ResilientStorage\Exceptions\StorageAuthenticationException;
use Ephort\ResilientStorage\Filesystem\ResilientFilesystemAdapter;
use Ephort\ResilientStorage\Filesystem\StorageCoordinator;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Ephort\ResilientStorage\Tests\Fixtures\FaultingFilesystemAdapter;
use Illuminate\Contracts\Cache\Factory;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Support\Facades\Event;
use League\Flysystem\Config;
use League\Flysystem\FilesystemAdapter;
use League\Flysystem\UnableToReadFile;
use League\Flysystem\Visibility;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.health.failure_threshold' => 1,
        'resilient-storage.health.throttle_failure_threshold' => 1,
        'resilient-storage.health.recovery_threshold' => 2,
        'resilient-storage.health.circuit_cooldown' => 60,
        'resilient-storage.spool.max_object_size' => 1024 * 1024,
    ]);

    $this->migratePackageDatabase();
});

/**
 * @return array{
 *     filesystem: ResilientFilesystemAdapter,
 *     preferred: ($preferred is null ? FaultingFilesystemAdapter : FilesystemAdapter),
 *     fallback: FaultingFilesystemAdapter,
 *     mapping: LogicalDiskMapping,
 *     states: StorageStateManager
 * }
 */
function readBehaviorFilesystem(bool $fallbackReady = false, ?FilesystemAdapter $preferred = null): array
{
    $mapping = LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
            'automatic_failover' => true,
        ],
    );
    $preferred ??= new FaultingFilesystemAdapter;
    $fallback = new FaultingFilesystemAdapter;
    $states = app(StorageStateManager::class);
    $states->initialize($mapping);

    if ($fallbackReady) {
        $states->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);
    }

    $spool = app(TemporaryStreamSpool::class);
    $coordinator = new StorageCoordinator(
        mapping: $mapping,
        preferred: $preferred,
        fallback: $fallback,
        states: $states,
        outbox: app(ReplicationOutbox::class),
        failures: app(BackendFailureClassifier::class),
        spool: $spool,
        cache: app(Factory::class),
        events: app(EventDispatcher::class),
    );

    return [
        'filesystem' => new ResilientFilesystemAdapter(coordinator: $coordinator, spool: $spool),
        'preferred' => $preferred,
        'fallback' => $fallback,
        'mapping' => $mapping,
        'states' => $states,
    ];
}

it('fails over once and retries an unavailable preferred read on the fallback', function (): void {
    // Arrange
    Event::fake();
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::READ,
        failure: new RuntimeException('connection timed out'),
    );
    $context['fallback']->seedFile(path: 'reports/annual.txt', contents: 'fallback bytes');

    // Act
    $contents = $context['filesystem']->read('reports/annual.txt');
    $state = $context['states']->current('documents');

    // Assert
    expect($contents)->toBe('fallback bytes')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::READ, 'reports/annual.txt'))->toBe(1)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'reports/annual.txt'))->toBe(1)
        ->and($state->activeBackend)->toBe('documents-fallback')
        ->and($state->epoch)->toBe(3)
        ->and($state->preferredConsecutiveFailures)->toBe(1)
        ->and($state->fallbackConsecutiveSuccesses)->toBe(1);
    Event::assertDispatched(
        StorageFailedOver::class,
        fn (StorageFailedOver $event): bool => $event->logicalDisk === 'documents'
            && $event->backendRole === BackendRole::Fallback
            && $event->epoch === 3
            && $event->operationUuid === null
            && $event->context['operation'] === 'read',
    );
});

it('hides the reserved namespace from shallow listings', function (): void {
    // Arrange
    $context = readBehaviorFilesystem();
    $context['preferred']->seedFile(path: '.resilient-storage/probes/probe.txt', contents: 'probe');
    $context['preferred']->seedFile(path: 'reports/annual.txt', contents: 'report');

    // Act
    $paths = collect($context['filesystem']->listContents('', false))
        ->map(fn ($attributes): string => $attributes->path())
        ->all();

    // Assert
    expect($paths)->toContain('reports')
        ->not->toContain('.resilient-storage');
});

it('does not fail over or consult the fallback for a genuinely missing read', function (): void {
    // Arrange
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['fallback']->seedFile(path: 'missing.txt', contents: 'stale fallback bytes');

    // Act
    $read = fn (): string => $context['filesystem']->read('missing.txt');

    // Assert
    expect($read)->toThrow(UnableToReadFile::class)
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::READ, 'missing.txt'))->toBe(1)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'missing.txt'))->toBe(0)
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-primary')
        ->and($context['states']->current('documents')->epoch)->toBe(2)
        ->and($context['states']->current('documents')->preferredConsecutiveFailures)->toBe(0);
});

it('fails closed on authentication errors without reading from the fallback', function (): void {
    // Arrange
    Event::fake();
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::READ,
        failure: new RuntimeException('access denied', 403),
    );
    $context['fallback']->seedFile(path: 'private.txt', contents: 'must not be returned');

    // Act
    $read = fn (): string => $context['filesystem']->read('private.txt');

    // Assert
    expect($read)->toThrow(StorageAuthenticationException::class, 'Authentication failed')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::READ, 'private.txt'))->toBe(1)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'private.txt'))->toBe(0)
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-primary');
    Event::assertDispatched(
        StorageAuthenticationFailed::class,
        fn (StorageAuthenticationFailed $event): bool => $event->logicalDisk === 'documents'
            && $event->backendRole === BackendRole::Preferred
            && $event->epoch === 2
            && $event->operationUuid === null
            && $event->context === ['operation' => 'read'],
    );
});

it('returns false for a missing existence check without failing over', function (): void {
    // Arrange
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['fallback']->seedFile(path: 'missing.txt', contents: 'stale fallback bytes');

    // Act
    $exists = $context['filesystem']->fileExists('missing.txt');

    // Assert
    expect($exists)->toBeFalse()
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::FILE_EXISTS, 'missing.txt'))->toBe(1)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::FILE_EXISTS, 'missing.txt'))->toBe(0)
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-primary');
});

it('does not cut over while unfinished replication can leave the fallback stale', function (): void {
    // Arrange
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['preferred']->seedFile(path: 'current.txt', contents: 'current bytes');
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('connection timed out'),
    );
    $context['filesystem']->write('pending.txt', 'pending bytes', new Config);
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::READ,
        failure: new RuntimeException('connection timed out'),
    );

    // Act
    $read = fn (): string => $context['filesystem']->read('current.txt');

    // Assert
    expect($read)->toThrow(NoStorageBackendAvailableException::class)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'current.txt'))->toBe(0)
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-primary');
});

it('reports no backend when the preferred is unavailable and the fallback cannot establish existence', function (): void {
    // Arrange
    $context = readBehaviorFilesystem(fallbackReady: true);
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::READ,
        failure: new RuntimeException('connection timed out'),
    );

    // Act
    $read = fn (): string => $context['filesystem']->read('unknown.txt');

    // Assert
    expect($read)->toThrow(NoStorageBackendAvailableException::class, 'fallback could not establish')
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'unknown.txt'))->toBe(1);
});

function failOverDuringPreparedWrite(LogicalDiskMapping $mapping, StorageStateManager $states): void
{
    $mutation = app(ReplicationOutbox::class)->withPreparedMutation(
        mapping: $mapping,
        path: 'changing.txt',
        type: ReplicationOperationType::Copy,
        checksum: hash('sha256', 'new bytes'),
        objectMetadata: [],
        at: CarbonImmutable::now(),
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $states->failOver(
        mapping: $mapping,
        expectedEpoch: 2,
        excludingOperationUuid: $mutation->operationUuid,
    );
}

it('rechecks the generation before retrying a read after a concurrent writer fails over', function (): void {
    // Arrange
    $preferred = Mockery::mock(FilesystemAdapter::class);
    $context = readBehaviorFilesystem(fallbackReady: true, preferred: $preferred);
    $context['fallback']->seedFile(path: 'changing.txt', contents: 'stale bytes');
    $preferred->shouldReceive('read')->once()->with('changing.txt')->andReturnUsing(function () use ($context): never {
        failOverDuringPreparedWrite($context['mapping'], $context['states']);

        throw new RuntimeException('connection timed out');
    });

    // Act
    $read = fn (): string => $context['filesystem']->read('changing.txt');

    // Assert
    expect($read)->toThrow(NoStorageBackendAvailableException::class, 'not yet readable')
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-fallback')
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'changing.txt'))->toBe(0);
});

it('does not read stale fallback bytes while a failover-triggering generation is still preparing', function (): void {
    // Arrange
    $context = readBehaviorFilesystem(fallbackReady: true);
    failOverDuringPreparedWrite($context['mapping'], $context['states']);
    $context['fallback']->seedFile(path: 'changing.txt', contents: 'stale bytes');
    $connection = (new ObjectState)->getConnection();
    $reader = $connection->getRawReadPdo();
    $connection->setReadPdo(static fn () => throw new RuntimeException('Cannot trust the lagging replica.'));

    // Act
    $read = fn (): string => $context['filesystem']->read('changing.txt');

    // Assert
    try {
        expect($read)->toThrow(NoStorageBackendAvailableException::class, 'not yet readable')
            ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'changing.txt'))->toBe(0);
    } finally {
        $connection->setReadPdo($reader);
    }
});

it('serves streams existence and metadata from the active backend', function (): void {
    // Arrange
    $context = readBehaviorFilesystem();
    $context['preferred']->seedFile(
        path: 'reports/metadata.txt',
        contents: 'metadata bytes',
        visibility: Visibility::PRIVATE,
        mimeType: 'text/custom',
    );
    $lastModified = $context['preferred']->storedLastModified('reports/metadata.txt');

    // Act
    $stream = $context['filesystem']->readStream('reports/metadata.txt');
    $contents = stream_get_contents($stream);
    fclose($stream);

    // Assert
    expect($contents)->toBe('metadata bytes')
        ->and($context['filesystem']->fileExists('reports/metadata.txt'))->toBeTrue()
        ->and($context['filesystem']->directoryExists('reports'))->toBeTrue()
        ->and($context['filesystem']->fileSize('reports/metadata.txt')->fileSize())->toBe(14)
        ->and($context['filesystem']->lastModified('reports/metadata.txt')->lastModified())->toBe($lastModified)
        ->and($context['filesystem']->mimeType('reports/metadata.txt')->mimeType())->toBe('text/custom')
        ->and($context['filesystem']->visibility('reports/metadata.txt')->visibility())
        ->toBe(Visibility::PRIVATE);
});
