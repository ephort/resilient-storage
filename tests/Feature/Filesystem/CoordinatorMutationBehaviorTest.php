<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Events\StorageAuthenticationFailed;
use Ephort\ResilientStorage\Events\StorageReplicationPermanentlyFailed;
use Ephort\ResilientStorage\Exceptions\InvalidLogicalDiskMappingException;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Exceptions\NoStorageBackendAvailableException;
use Ephort\ResilientStorage\Exceptions\StorageAuthenticationException;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Ephort\ResilientStorage\Filesystem\ResilientFilesystemAdapter;
use Ephort\ResilientStorage\Filesystem\StorageCoordinator;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Ephort\ResilientStorage\Jobs\ReplicateStorageOperation;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Ephort\ResilientStorage\State\ReplicationAdmission;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageJobDispatcher;
use Ephort\ResilientStorage\Tests\Fixtures\FaultingFilesystemAdapter;
use Illuminate\Contracts\Cache\Factory;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Str;
use League\Flysystem\Config;
use League\Flysystem\UnableToDeleteFile;
use League\Flysystem\UnableToReadFile;
use League\Flysystem\UnableToRetrieveMetadata;
use League\Flysystem\UnableToSetVisibility;
use League\Flysystem\UnableToWriteFile;
use League\Flysystem\Visibility;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.health.failure_threshold' => 1,
        'resilient-storage.health.throttle_failure_threshold' => 1,
        'resilient-storage.health.recovery_threshold' => 2,
        'resilient-storage.health.circuit_cooldown' => 60,
        'resilient-storage.standby.enabled' => true,
        'resilient-storage.spool.max_object_size' => 1024 * 1024,
    ]);

    $this->migratePackageDatabase();
});

/**
 * @return array{
 *     filesystem: ResilientFilesystemAdapter,
 *     preferred: FaultingFilesystemAdapter,
 *     fallback: FaultingFilesystemAdapter,
 *     mapping: LogicalDiskMapping,
 *     states: StorageStateManager
 * }
 */
function mutationBehaviorFilesystem(
    bool $fallbackReady = false,
    bool $dispatchJobs = false,
    ?Closure $clock = null,
): array {
    $mapping = LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
            'automatic_failover' => true,
        ],
    );
    $preferred = new FaultingFilesystemAdapter;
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
        jobs: $dispatchJobs ? app(StorageJobDispatcher::class) : null,
        clock: $clock,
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

it('writes synchronously to both backends and records completed operation and object state', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $contents = "phase-three\0bytes";
    $config = new Config([
        Config::OPTION_VISIBILITY => Visibility::PRIVATE,
        'Metadata' => ['customer' => '42'],
    ]);

    // Act
    $context['filesystem']->write('reports/annual.bin', $contents, $config);
    $object = ObjectState::query()->where('path', 'reports/annual.bin')->firstOrFail();
    $operation = ReplicationOperation::query()->where('path', 'reports/annual.bin')->firstOrFail();
    $writeMetadata = $context['preferred']->capturedWriteConfigs('reports/annual.bin')[0]['Metadata'];

    // Assert
    expect($context['preferred']->storedContents('reports/annual.bin'))->toBe($contents)
        ->and($context['fallback']->storedContents('reports/annual.bin'))->toBe($contents)
        ->and($object->desired_state)->toBe(DesiredObjectState::Present)
        ->and($object->generation)->toBe(1)
        ->and($object->checksum)->toBe(hash('sha256', $contents))
        ->and($object->latest_operation_uuid)->toBe($operation->uuid)
        ->and($operation->operation_type)->toBe(ReplicationOperationType::Copy)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->authoritative_backend)->toBe('documents-primary')
        ->and($operation->source_backend)->toBe('documents-primary')
        ->and($operation->target_backend)->toBe('documents-fallback')
        ->and($operation->source_applied_at)->not->toBeNull()
        ->and($operation->target_applied_at)->not->toBeNull()
        ->and($operation->completed_at)->not->toBeNull()
        ->and($operation->object_metadata)->toEqual([
            'visibility' => Visibility::PRIVATE,
            'metadata' => ['customer' => '42'],
        ])
        ->and($writeMetadata)->toMatchArray([
            'customer' => '42',
            'resilient-operation-uuid' => $operation->uuid,
            'resilient-generation' => 1,
            'resilient-checksum' => hash('sha256', $contents),
            'resilient-visibility' => Visibility::PRIVATE,
        ]);
});

it('uses declared visibility without ACL operations for bucket-policy-managed backends', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents-primary.driver' => 's3',
        'filesystems.disks.documents-fallback.driver' => 's3',
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
        'resilient-storage.visibility.backends.documents-fallback' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
    ]);
    $context = mutationBehaviorFilesystem();

    // Act
    $context['filesystem']->write('public/policy.txt', 'policy content', new Config);
    $context['filesystem']->copy('public/policy.txt', 'public/policy-copy.txt', new Config);
    $context['filesystem']->setVisibility('public/policy-copy.txt', Visibility::PUBLIC);
    $visibility = $context['filesystem']->visibility('public/policy-copy.txt')->visibility();
    $operation = ReplicationOperation::query()->where('path', 'public/policy.txt')->firstOrFail();
    $preferredConfig = $context['preferred']->capturedWriteConfigs('public/policy.txt')[0];
    $fallbackConfig = $context['fallback']->capturedWriteConfigs('public/policy.txt')[0];

    // Assert
    expect($preferredConfig)->not->toHaveKey(Config::OPTION_VISIBILITY)
        ->and($fallbackConfig)->not->toHaveKey(Config::OPTION_VISIBILITY)
        ->and($preferredConfig['Metadata'])->toMatchArray(['resilient-visibility' => Visibility::PUBLIC])
        ->and($fallbackConfig['Metadata'])->toMatchArray(['resilient-visibility' => Visibility::PUBLIC])
        ->and($operation->object_metadata['visibility'])->toBe(Visibility::PUBLIC)
        ->and($visibility)->toBe(Visibility::PUBLIC)
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::VISIBILITY))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::VISIBILITY))->toBe(0)
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::SET_VISIBILITY))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::SET_VISIBILITY))->toBe(0);
});

it('forces bounded single-request uploads for S3 writes', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents-primary.driver' => 's3',
        'filesystems.disks.documents-fallback.driver' => 's3',
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => true,
        ],
        'resilient-storage.visibility.backends.documents-fallback' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => true,
        ],
    ]);
    $context = mutationBehaviorFilesystem();
    $contents = 'bounded upload';

    // Act
    $context['filesystem']->write('bounded.txt', $contents, new Config);

    // Assert
    expect($context['preferred']->capturedWriteConfigs('bounded.txt')[0]['mup_threshold'])
        ->toBe(strlen($contents) + 1)
        ->and($context['fallback']->capturedWriteConfigs('bounded.txt')[0]['mup_threshold'])
        ->toBe(strlen($contents) + 1);
});

it('does not start a physical write without enough mutation lock time remaining', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.locks.ttl_seconds' => 20,
        'resilient-storage.locks.wait_seconds' => 1,
        'resilient-storage.timeouts.operation' => 10,
        'resilient-storage.timeouts.process' => 5,
        'resilient-storage.timeouts.lease' => 15,
        'resilient-storage.standby.timeout' => 5,
    ]);
    $times = [100.0, 106.0];
    $context = mutationBehaviorFilesystem(clock: static function () use (&$times): float {
        return array_shift($times) ?? 106.0;
    });

    // Act
    $write = fn () => $context['filesystem']->write('late.txt', 'content', new Config);

    // Assert
    expect($write)->toThrow(
        StorageObjectLockTimeoutException::class,
        'insufficient time remaining',
    )->and($context['preferred']->callCount(FaultingFilesystemAdapter::WRITE_STREAM))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::WRITE_STREAM))->toBe(0);
});

it('rejects visibility that conflicts with a bucket policy', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents-primary.driver' => 's3',
        'filesystems.disks.documents-fallback.driver' => 's3',
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
        'resilient-storage.visibility.backends.documents-fallback' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
    ]);
    $context = mutationBehaviorFilesystem();

    // Act / Assert
    expect(fn () => $context['filesystem']->write(
        'public/private-request.txt',
        'content',
        new Config([Config::OPTION_VISIBILITY => Visibility::PRIVATE]),
    ))->toThrow(InvalidStorageConfigurationException::class, 'conflicts with bucket policy')
        ->and(ObjectState::query()->where('path', 'public/private-request.txt')->exists())->toBeFalse();

    expect(fn () => $context['filesystem']->write(
        'public/private-directory-request.txt',
        'content',
        new Config([Config::OPTION_DIRECTORY_VISIBILITY => Visibility::PRIVATE]),
    ))->toThrow(InvalidStorageConfigurationException::class, 'conflicts with bucket policy')
        ->and(ObjectState::query()->where('path', 'public/private-directory-request.txt')->exists())->toBeFalse();

    expect(fn () => $context['filesystem']->createDirectory(
        'public/private-directory',
        new Config([Config::OPTION_DIRECTORY_VISIBILITY => Visibility::PRIVATE]),
    ))->toThrow(InvalidStorageConfigurationException::class, 'conflicts with bucket policy')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::CREATE_DIRECTORY))->toBe(0);
});

it('blocks directory markers during adoption before calling the provider', function (): void {
    $context = mutationBehaviorFilesystem();
    FailoverState::sole()->update(['adoption_uuid' => (string) Str::uuid()]);

    expect(fn () => $context['filesystem']->createDirectory('archive', new Config))
        ->toThrow(InvalidStorageConfigurationException::class, 'adoption')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::CREATE_DIRECTORY))->toBe(0);
});

it('cannot reuse adopted readiness or history for a different root under the same backend name', function (): void {
    $context = mutationBehaviorFilesystem(fallbackReady: true);
    config()->set('filesystems.disks', [
        'documents' => ['driver' => 'resilient', 'preferred' => 'documents-primary', 'fallback' => 'documents-fallback'],
        'documents-primary' => ['driver' => 's3', 'bucket' => 'originals'],
        'documents-fallback' => ['driver' => 's3', 'bucket' => 'replicas'],
    ]);
    $layout = new AdoptionLayout('documents', app(RcloneConfigurationFactory::class));
    $state = FailoverState::sole();
    $state->update(['adopted_namespace' => $layout->namespaceFingerprint]);
    $disk = $context['filesystem'];
    $disk->write('doc', 'original', new Config);
    $operation = ReplicationOperation::sole();
    $operation->update(['status' => ReplicationStatus::Pending]);
    config()->set('filesystems.disks.documents-fallback.root', 'different');

    expect(fn () => $disk->read('doc'))->toThrow(InvalidStorageConfigurationException::class)
        ->and(fn () => $disk->delete('doc'))->toThrow(InvalidLogicalDiskMappingException::class)
        ->and(fn () => $context['states']->failOver($context['mapping'], $state->epoch))->toThrow(InvalidLogicalDiskMappingException::class)
        ->and(ReplicationAdmission::candidates(CarbonImmutable::now(), 1))->toBe([])
        ->and(ReplicationAdmission::reserve($operation->uuid, CarbonImmutable::now()))->toBeFalse()
        ->and(ObjectState::sole()->generation)->toBe(1);

    config()->set('filesystems.disks.documents-fallback.root', null);
    expect($disk->read('doc'))->toBe('original')
        ->and(ReplicationAdmission::candidates(CarbonImmutable::now(), 1))->toBe([$operation->uuid]);
});

it('cannot create untracked directory markers after adoption', function (): void {
    $context = mutationBehaviorFilesystem();
    FailoverState::sole()->update(['adopted_namespace' => hash('sha256', 'fixture')]);

    expect(fn () => $context['filesystem']->createDirectory('archive', new Config))
        ->toThrow(InvalidStorageConfigurationException::class, 'implicit directories')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::CREATE_DIRECTORY))->toBe(0);
});

it('checks object existence without ACL calls for bucket-policy visibility', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents-primary.driver' => 's3',
        'filesystems.disks.documents-fallback.driver' => 's3',
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
        'resilient-storage.visibility.backends.documents-fallback' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => Visibility::PUBLIC,
        ],
    ]);
    $context = mutationBehaviorFilesystem();

    // Act / Assert
    expect(fn () => $context['filesystem']->visibility('missing.txt'))
        ->toThrow(UnableToRetrieveMetadata::class)
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::FILE_SIZE, 'missing.txt'))->toBe(1)
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::VISIBILITY))->toBe(0);
});

it('rejects writes in the reserved internal namespace', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();

    // Act / Assert
    expect(fn () => $context['filesystem']->write(
        '.resilient-storage/probes/application.txt',
        'content',
        new Config,
    ))->toThrow(InvalidArgumentException::class, 'reserved for resilient storage internals');
});

function standbyHttpFailure(int $status): RuntimeException
{
    return new class($status) extends RuntimeException
    {
        public function __construct(private int $status)
        {
            parent::__construct('provider failure');
        }

        public function getStatusCode(): int
        {
            return $this->status;
        }
    };
}

it('uses provider evidence rather than the standby object name', function (string $path, int $status): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: UnableToWriteFile::atLocation(
            $path, "PUT https://example.invalid/{$path} failed", standbyHttpFailure($status),
        ),
    );

    // Act
    $write = fn () => $context['filesystem']->write($path, 'authoritative bytes', new Config);
    if ($status === 403) {
        expect($write)->toThrow(StorageAuthenticationException::class);
    } else {
        $write();
    }

    // Assert
    $operation = ReplicationOperation::query()->sole();
    expect($context['preferred']->storedContents($path))->toBe('authoritative bytes')
        ->and($operation->status)->toBe($status === 403 ? ReplicationStatus::Failed : ReplicationStatus::Pending)
        ->and($operation->execution_failures)->toBe($status === 403 ? 1 : 0)
        ->and(FailoverState::query()->sole()->fallback_suspended)->toBe($status === 503);
})->with([['reports/ordinary.txt', 503], ['reports/AccessDenied.txt', 503], ['reports/quota exceeded.txt', 503], ['reports/ordinary.txt', 403]]);

it('replays identical bytes on fallback without contacting the suspended preferred again', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem(fallbackReady: true);
    $contents = "repeatable\0payload";
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: standbyHttpFailure(503),
    );

    // Act
    $context['filesystem']->write('failover.bin', $contents, new Config);
    $operation = ReplicationOperation::query()->where('path', 'failover.bin')->firstOrFail();

    // Assert
    expect($context['preferred']->capturedWriteBytes('failover.bin'))->toBe([$contents])
        ->and(FailoverState::query()->sole()->preferred_suspended)->toBeTrue()
        ->and($context['fallback']->capturedWriteBytes('failover.bin'))->toBe([$contents])
        ->and($context['fallback']->storedContents('failover.bin'))->toBe($contents)
        ->and($context['states']->current('documents')->activeBackend)->toBe('documents-fallback')
        ->and($operation->authoritative_backend)->toBe('documents-fallback')
        ->and($operation->source_backend)->toBe('documents-fallback')
        ->and($operation->target_backend)->toBe('documents-primary')
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->last_error)->toBeNull();
});

it('keeps new writes and tombstones pending without standby calls or dispatch during an outage', function (): void {
    // Arrange
    Bus::fake();
    $context = mutationBehaviorFilesystem(dispatchJobs: true);
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: standbyHttpFailure(503),
    );

    // Act
    $context['filesystem']->write('first.txt', 'first', new Config);
    $context['filesystem']->write('second.txt', 'second', new Config);
    $context['filesystem']->delete('first.txt');
    $copy = ReplicationOperation::query()->where('path', 'second.txt')->sole();
    $delete = ReplicationOperation::query()->where('operation_type', ReplicationOperationType::Delete->value)->sole();

    // Assert
    expect(FailoverState::query()->sole()->fallback_suspended)->toBeTrue()
        ->and($context['fallback']->callCount())->toBe(1)
        ->and($context['preferred']->storedContents('second.txt'))->toBe('second')
        ->and($copy->status)->toBe(ReplicationStatus::Pending)
        ->and($copy->source_applied_at)->not->toBeNull()
        ->and($copy->target_applied_at)->toBeNull()
        ->and($delete->status)->toBe(ReplicationStatus::Pending)
        ->and($delete->generation)->toBe(2)
        ->and(ObjectState::query()->where('path', 'first.txt')->sole()->tombstoned_at)->not->toBeNull();
    Bus::assertNotDispatched(ReplicateStorageOperation::class);
});

it('requires a healthy copy source but only a healthy delete target', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::READ,
        failure: standbyHttpFailure(503),
    );
    expect(fn () => $context['filesystem']->read('down.txt'))->toThrow(NoStorageBackendAvailableException::class);

    // Act
    $context['filesystem']->write('new.txt', 'authoritative', new Config);
    $contents = $context['filesystem']->read('new.txt');
    $context['filesystem']->delete('old.txt');

    // Assert
    expect($contents)->toBe('authoritative')
        ->and(FailoverState::query()->sole()->preferred_suspended)->toBeTrue()
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::WRITE_STREAM))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::DELETE))->toBe(1)
        ->and(ReplicationOperation::query()->where('path', 'new.txt')->sole()->status)->toBe(ReplicationStatus::Pending)
        ->and(ReplicationOperation::query()->where('path', 'old.txt')->sole()->status)->toBe(ReplicationStatus::Completed);
});

it('suspends standby only after the configured threshold', function (int $status, string $setting): void {
    // Arrange
    config()->set("resilient-storage.health.{$setting}", 2);
    $context = mutationBehaviorFilesystem();
    $context['fallback']->queueFailures(
        FaultingFilesystemAdapter::WRITE_STREAM,
        standbyHttpFailure($status),
        standbyHttpFailure($status),
    );

    // Act
    $context['filesystem']->write('first.txt', 'first', new Config);
    $first = FailoverState::query()->sole();
    $context['filesystem']->write('second.txt', 'second', new Config);

    // Assert
    expect($first->fallback_suspended)->toBeFalse()
        ->and(FailoverState::query()->sole()->fallback_suspended)->toBeTrue()
        ->and(FailoverState::query()->sole()->fallback_consecutive_failures)->toBe(2)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::WRITE_STREAM))->toBe(2);
})->with([[503, 'failure_threshold'], [429, 'throttle_failure_threshold']]);

it('backs off a throttled standby before the suspension threshold', function (): void {
    // Arrange
    Bus::fake();
    setStorageTestNow('2026-01-01 12:00:00');
    config()->set([
        'resilient-storage.health.throttle_failure_threshold' => 3,
        'resilient-storage.retry_backoff' => [45],
    ]);
    $context = mutationBehaviorFilesystem(dispatchJobs: true);
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('slow down', 429),
    );

    // Act
    $context['filesystem']->write('limited.txt', 'bytes', new Config);
    $operation = ReplicationOperation::query()->sole();

    // Assert
    expect($operation->available_at->equalTo(CarbonImmutable::now()->addSeconds(45)))->toBeTrue()
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and(FailoverState::query()->sole()->fallback_suspended)->toBeFalse();
    Bus::assertNotDispatched(ReplicateStorageOperation::class);
});

it('fails closed on integrity errors wrapped as provider outages', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem(fallbackReady: true);
    $context['preferred']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('unavailable', 503, new RuntimeException('checksum mismatch')),
    );

    // Act
    $write = fn () => $context['filesystem']->write('bad.txt', 'bytes', new Config);

    // Assert
    expect($write)->toThrow(InvalidStorageConfigurationException::class)
        ->and(FailoverState::query()->sole()->preferred_suspended)->toBeFalse()
        ->and($context['fallback']->callCount())->toBe(0);
});

it('returns successfully when the standby write fails and leaves replication pending', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('connection timed out'),
    );

    // Act
    $context['filesystem']->write('pending.txt', 'authoritative bytes', new Config);
    $operation = ReplicationOperation::query()->where('path', 'pending.txt')->firstOrFail();

    // Assert
    expect($context['preferred']->storedContents('pending.txt'))->toBe('authoritative bytes')
        ->and($context['fallback']->storedPaths())->not->toContain('pending.txt')
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->authoritative_backend)->toBe('documents-primary')
        ->and($operation->source_applied_at)->not->toBeNull()
        ->and($operation->target_applied_at)->toBeNull()
        ->and($operation->completed_at)->toBeNull()
        ->and($operation->last_error)->toBe(RuntimeException::class);
});

it('fails closed and emits an event when standby authentication fails', function (): void {
    // Arrange
    Event::fake();
    $context = mutationBehaviorFilesystem();
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('unavailable', 503, new RuntimeException('secret denied', 403)),
    );

    // Act
    $write = fn () => $context['filesystem']->write('protected.txt', 'authoritative bytes', new Config);

    // Assert
    expect($write)->toThrow(StorageAuthenticationException::class)
        ->and(FailoverState::query()->sole()->fallback_suspended)->toBeFalse()
        ->and($context['preferred']->storedContents('protected.txt'))->toBe('authoritative bytes');
    $operation = ReplicationOperation::query()->where('path', 'protected.txt')->firstOrFail();
    expect($operation->status)->toBe(ReplicationStatus::Failed);
    Event::assertDispatched(StorageReplicationPermanentlyFailed::class);
    Event::assertDispatched(
        StorageAuthenticationFailed::class,
        fn (StorageAuthenticationFailed $event): bool => $event->backendRole === BackendRole::Fallback
            && $event->epoch === 1
            && $event->operationUuid === $operation->uuid
            && $event->context === ['operation' => 'write'],
    );
});

it('dispatches committed pending work when only a raw timeout message suggests downtime', function (): void {
    // Arrange
    Bus::fake();
    $context = mutationBehaviorFilesystem(dispatchJobs: true);
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::WRITE_STREAM,
        failure: new RuntimeException('connection timed out'),
    );

    // Act
    $context['filesystem']->write('queued.txt', 'authoritative bytes', new Config);
    $operation = ReplicationOperation::query()->where('path', 'queued.txt')->firstOrFail();

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Pending)
        ->and(FailoverState::query()->sole()->fallback_suspended)->toBeFalse();
    Bus::assertDispatched(
        ReplicateStorageOperation::class,
        fn ($job): bool => $job->operationUuid === $operation->uuid,
    );
});

it('creates a tombstone that masks stale fallback data from reads existence checks and listings', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->seedFile(path: 'archive/deleted.txt', contents: 'current bytes');
    $context['fallback']->seedFile(path: 'archive/deleted.txt', contents: 'stale bytes');
    $context['preferred']->seedFile(path: 'archive/visible.txt', contents: 'visible bytes');
    $context['fallback']->seedFile(path: 'archive/visible.txt', contents: 'visible bytes');
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::DELETE,
        failure: new RuntimeException('connection timed out'),
    );

    // Act
    $context['filesystem']->delete('archive/deleted.txt');
    $object = ObjectState::query()->where('path', 'archive/deleted.txt')->firstOrFail();
    $operation = ReplicationOperation::query()->where('path', 'archive/deleted.txt')->firstOrFail();
    $context['preferred']->seedFile(path: 'archive/deleted.txt', contents: 'stale active bytes');
    $context['preferred']->resetRecordings();
    $context['fallback']->resetRecordings();
    $exists = $context['filesystem']->fileExists('archive/deleted.txt');
    $read = fn (): string => $context['filesystem']->read('archive/deleted.txt');
    $listedPaths = array_map(
        static fn ($entry): string => $entry->path(),
        iterator_to_array($context['filesystem']->listContents('archive', true), false),
    );

    // Assert
    expect($context['fallback']->storedContents('archive/deleted.txt'))->toBe('stale bytes')
        ->and($object->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($object->tombstoned_at)->not->toBeNull()
        ->and($operation->operation_type)->toBe(ReplicationOperationType::Delete)
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($exists)->toBeFalse()
        ->and($read)->toThrow(UnableToReadFile::class, 'logically deleted')
        ->and($listedPaths)->toContain('archive/visible.txt')
        ->and($listedPaths)->not->toContain('archive/deleted.txt')
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::LIST_CONTENTS, 'archive'))->toBe(1)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::READ, 'archive/deleted.txt'))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::FILE_EXISTS, 'archive/deleted.txt'))->toBe(0)
        ->and($context['fallback']->callCount())->toBe(0);
});

it('copies content and visibility to both backends with completed destination state', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->seedFile(
        path: 'source.txt',
        contents: 'copy me',
        visibility: Visibility::PRIVATE,
    );
    $context['fallback']->seedFile(
        path: 'source.txt',
        contents: 'copy me',
        visibility: Visibility::PRIVATE,
    );

    // Act
    $context['filesystem']->copy('source.txt', 'copies/destination.txt', new Config);
    $operation = ReplicationOperation::query()->where('path', 'copies/destination.txt')->firstOrFail();

    // Assert
    expect($context['preferred']->storedContents('source.txt'))->toBe('copy me')
        ->and($context['preferred']->storedContents('copies/destination.txt'))->toBe('copy me')
        ->and($context['fallback']->storedContents('copies/destination.txt'))->toBe('copy me')
        ->and($context['preferred']->visibility('copies/destination.txt')->visibility())->toBe(Visibility::PRIVATE)
        ->and($context['fallback']->visibility('copies/destination.txt')->visibility())->toBe(Visibility::PRIVATE)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->object_metadata)->toBe([
            'visibility' => Visibility::PRIVATE,
            'content_type' => 'text/plain',
        ])
        ->and(ObjectState::query()->where('path', 'source.txt')->exists())->toBeFalse();
});

it('does not confirm private visibility while a public standby still needs repair', function (bool $standbyEnabled): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $path = 'public/photo.jpg';
    foreach (['preferred', 'fallback'] as $backend) {
        $context[$backend]->seedFile(path: $path, contents: 'jpeg bytes', visibility: Visibility::PUBLIC, mimeType: 'image/jpeg');
    }
    config()->set('resilient-storage.standby.enabled', $standbyEnabled);
    if ($standbyEnabled) {
        $context['fallback']->failNext(
            operation: FaultingFilesystemAdapter::WRITE_STREAM,
            failure: UnableToWriteFile::atLocation($path, 'Service unavailable', standbyHttpFailure(503)),
        );
    }

    // Act
    $revoke = fn () => $context['filesystem']->setVisibility($path, Visibility::PRIVATE);

    // Assert
    expect($revoke)->toThrow(UnableToSetVisibility::class);
    $operation = ReplicationOperation::query()->sole();
    expect($context['preferred']->visibility($path)->visibility())->toBe(Visibility::PRIVATE)
        ->and($context['fallback']->visibility($path)->visibility())->toBe(Visibility::PUBLIC)
        ->and($operation->status)->toBe(ReplicationStatus::Pending)
        ->and($operation->object_metadata['visibility'])->toBe(Visibility::PRIVATE);
})->with(['standby disabled' => false, 'standby unavailable' => true]);

it('changes visibility through a replicated generation while preserving content type', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->seedFile(
        path: 'public/photo.jpg',
        contents: 'jpeg bytes',
        visibility: Visibility::PUBLIC,
        mimeType: 'image/jpeg',
    );

    // Act
    $context['filesystem']->setVisibility('public/photo.jpg', Visibility::PRIVATE);
    $operation = ReplicationOperation::query()->where('path', 'public/photo.jpg')->firstOrFail();

    // Assert
    expect($context['preferred']->storedContents('public/photo.jpg'))->toBe('jpeg bytes')
        ->and($context['fallback']->storedContents('public/photo.jpg'))->toBe('jpeg bytes')
        ->and($context['preferred']->visibility('public/photo.jpg')->visibility())->toBe(Visibility::PRIVATE)
        ->and($context['fallback']->visibility('public/photo.jpg')->visibility())->toBe(Visibility::PRIVATE)
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->object_metadata)->toBe([
            'visibility' => Visibility::PRIVATE,
            'content_type' => 'image/jpeg',
        ]);
});

it('carries adopted headers through visibility changes and moves with explicit overrides', function (): void {
    $context = mutationBehaviorFilesystem();
    $disk = $context['filesystem'];
    $disk->write('original.txt', 'bytes', new Config);
    $headers = ['CacheControl' => 'private', 'ContentDisposition' => 'attachment', 'ContentLanguage' => 'en'];
    ReplicationOperation::sole()->update(['object_metadata' => ['headers' => $headers]]);
    $disk->setVisibility('original.txt', Visibility::PRIVATE);
    $disk->setVisibility('original.txt', Visibility::PRIVATE);
    $disk->move('original.txt', 'moved.txt', new Config(['ContentLanguage' => 'da', 'Metadata' => ['owner' => 'test']]));

    foreach (['preferred', 'fallback'] as $side) {
        expect($context[$side]->capturedWriteConfigs('original.txt')[2])->toMatchArray($headers)
            ->and($context[$side]->capturedWriteConfigs('moved.txt')[0])->toMatchArray(['ContentLanguage' => 'da'] + $headers);
    }
    expect(ReplicationOperation::where('path', 'moved.txt')->sole()->object_metadata['headers'])
        ->toEqual(['ContentLanguage' => 'da'] + $headers);
});

it('preserves durable custom metadata through copy and visibility generations', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['filesystem']->write('managed-source.txt', 'managed bytes', new Config([
        Config::OPTION_VISIBILITY => Visibility::PUBLIC,
        'Metadata' => ['customer' => '42'],
    ]));

    // Act
    $context['filesystem']->copy('managed-source.txt', 'managed-copy.txt', new Config);
    $context['filesystem']->setVisibility('managed-copy.txt', Visibility::PRIVATE);
    $operation = ReplicationOperation::query()
        ->where('path', 'managed-copy.txt')
        ->orderByDesc('generation')
        ->firstOrFail();
    $writeConfig = $context['preferred']->capturedWriteConfigs('managed-copy.txt');

    // Assert
    expect($operation->object_metadata['metadata'])->toBe(['customer' => '42'])
        ->and($writeConfig)->toHaveCount(2)
        ->and($writeConfig[0]['Metadata'])->toMatchArray(['customer' => '42'])
        ->and($writeConfig[1]['Metadata'])->toMatchArray(['customer' => '42']);
});

it('moves by completing the destination copy before tombstoning and deleting the source', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->seedFile(path: 'incoming/file.txt', contents: 'move me');
    $context['fallback']->seedFile(path: 'incoming/file.txt', contents: 'move me');

    // Act
    $context['filesystem']->move('incoming/file.txt', 'processed/file.txt', new Config);
    $source = ObjectState::query()->where('path', 'incoming/file.txt')->firstOrFail();
    $destination = ObjectState::query()->where('path', 'processed/file.txt')->firstOrFail();
    $sourceOperation = ReplicationOperation::query()->where('path', 'incoming/file.txt')->firstOrFail();
    $destinationOperation = ReplicationOperation::query()->where('path', 'processed/file.txt')->firstOrFail();
    $preferredOrder = $context['preferred']->calls();
    $destinationWriteIndex = collect($preferredOrder)->search(
        fn (array $call): bool => $call['operation'] === FaultingFilesystemAdapter::WRITE_STREAM
            && $call['path'] === 'processed/file.txt',
    );
    $sourceDeleteIndex = collect($preferredOrder)->search(
        fn (array $call): bool => $call['operation'] === FaultingFilesystemAdapter::DELETE
            && $call['path'] === 'incoming/file.txt',
    );

    // Assert
    expect($context['preferred']->storedPaths())->not->toContain('incoming/file.txt')
        ->and($context['fallback']->storedPaths())->not->toContain('incoming/file.txt')
        ->and($context['preferred']->storedContents('processed/file.txt'))->toBe('move me')
        ->and($context['fallback']->storedContents('processed/file.txt'))->toBe('move me')
        ->and($source->desired_state)->toBe(DesiredObjectState::Deleted)
        ->and($destination->desired_state)->toBe(DesiredObjectState::Present)
        ->and($destinationOperation->operation_type)->toBe(ReplicationOperationType::Copy)
        ->and($sourceOperation->operation_type)->toBe(ReplicationOperationType::Delete)
        ->and($destinationOperation->status)->toBe(ReplicationStatus::Completed)
        ->and($sourceOperation->status)->toBe(ReplicationStatus::Completed)
        ->and($destinationWriteIndex)->toBeInt()
        ->and($sourceDeleteIndex)->toBeInt()
        ->and($destinationWriteIndex)->toBeLessThan($sourceDeleteIndex);
});

it('keeps a tombstone effective when a resurrection reaches no backend', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem(fallbackReady: true);
    $context['filesystem']->delete('deleted.txt');
    $context['preferred']->queueFailures(
        FaultingFilesystemAdapter::WRITE_STREAM,
        new RuntimeException('connection timed out'),
    );
    $context['fallback']->queueFailures(
        FaultingFilesystemAdapter::WRITE_STREAM,
        new RuntimeException('connection timed out'),
    );

    // Act
    $write = fn () => $context['filesystem']->write('deleted.txt', 'new bytes', new Config);

    // Assert
    expect($write)->toThrow(NoStorageBackendAvailableException::class)
        ->and(ObjectState::query()->where('path', 'deleted.txt')->firstOrFail()->desired_state)
        ->toBe(DesiredObjectState::Deleted)
        ->and($context['filesystem']->fileExists('deleted.txt'))->toBeFalse();
});

it('does not confirm deletion from a filename or wrapper reason during an outage', function (string $role, string $reason): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $path = 'reports/object not found.txt';
    $context[$role]->seedFile(path: $path, contents: 'still present');
    $context[$role]->failNext(
        operation: FaultingFilesystemAdapter::DELETE,
        failure: UnableToDeleteFile::atLocation($path, $reason, standbyHttpFailure(503)),
    );

    // Act
    $delete = fn () => $context['filesystem']->delete($path);
    if ($role === 'preferred') {
        expect($delete)->toThrow(NoStorageBackendAvailableException::class);
    } else {
        $delete();
    }

    // Assert
    $operation = ReplicationOperation::query()->sole();
    expect($context[$role]->storedContents($path))->toBe('still present')
        ->and($operation->status)->toBe($role === 'preferred' ? ReplicationStatus::Preparing : ReplicationStatus::Pending)
        ->and($operation->target_applied_at)->toBeNull()
        ->and(FailoverState::query()->sole()->{$role.'_suspended'})->toBeTrue();
})->with([['preferred', ''], ['fallback', ''], ['fallback', 'file does not exist']]);

it('completes a delete when the standby reports that the object is already absent', function (Throwable $failure): void {
    // Arrange
    $context = mutationBehaviorFilesystem();
    $context['preferred']->seedFile(path: 'already-gone.txt', contents: 'delete me');
    $context['fallback']->failNext(
        operation: FaultingFilesystemAdapter::DELETE,
        failure: $failure,
    );

    // Act
    $context['filesystem']->delete('already-gone.txt');
    $operation = ReplicationOperation::query()->where('path', 'already-gone.txt')->firstOrFail();

    // Assert
    expect($operation->status)->toBe(ReplicationStatus::Completed)
        ->and($operation->last_error)->toBeNull();
})->with([
    [UnableToDeleteFile::atLocation('already-gone.txt', 'file does not exist')],
    [UnableToDeleteFile::atLocation('already-gone.txt', '', standbyHttpFailure(404))],
    [new class extends RuntimeException
    {
        public function getAwsErrorCode(): string
        {
            return 'NoSuchKey';
        }
    }],
]);

it('recursively deletes a directory through one tombstone per snapshotted file', function (): void {
    // Arrange
    $context = mutationBehaviorFilesystem();

    foreach (['album/one.jpg', 'album/nested/two.jpg'] as $path) {
        $context['preferred']->seedFile(path: $path, contents: $path);
        $context['fallback']->seedFile(path: $path, contents: $path);
    }

    // Act
    $context['filesystem']->deleteDirectory('album');
    $objects = ObjectState::query()->orderBy('path')->get();
    $operations = ReplicationOperation::query()->orderBy('path')->get();

    // Assert
    expect($objects)->toHaveCount(2)
        ->and($objects->pluck('path')->all())->toBe(['album/nested/two.jpg', 'album/one.jpg'])
        ->and($objects->pluck('desired_state')->all())->toBe([
            DesiredObjectState::Deleted,
            DesiredObjectState::Deleted,
        ])
        ->and($operations)->toHaveCount(2)
        ->and($operations->pluck('status')->all())->toBe([
            ReplicationStatus::Completed,
            ReplicationStatus::Completed,
        ])
        ->and($context['preferred']->storedPaths())->toBe([])
        ->and($context['fallback']->storedPaths())->toBe([])
        ->and($context['preferred']->callCount(FaultingFilesystemAdapter::DELETE_DIRECTORY))->toBe(0)
        ->and($context['fallback']->callCount(FaultingFilesystemAdapter::DELETE_DIRECTORY))->toBe(0);
});
