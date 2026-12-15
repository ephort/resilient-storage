<?php

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Filesystem\ResilientFilesystemAdapter;
use Ephort\ResilientStorage\Filesystem\StorageCoordinator;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Tests\Fixtures\FaultingFilesystemAdapter;
use Illuminate\Contracts\Cache\Factory;
use League\Flysystem\Config;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.standby.enabled' => true,
        'resilient-storage.spool.path' => sys_get_temp_dir().'/resilient-storage-stream-write-'.bin2hex(random_bytes(8)),
        'resilient-storage.spool.max_object_size' => 16,
    ]);

    $this->migratePackageDatabase();
});

afterEach(function (): void {
    $spoolPath = config('resilient-storage.spool.path');

    foreach (glob($spoolPath.'/*') ?: [] as $file) {
        @unlink($file);
    }

    @rmdir($spoolPath);
});

/**
 * @return array{
 *     filesystem: ResilientFilesystemAdapter,
 *     preferred: FaultingFilesystemAdapter,
 *     fallback: FaultingFilesystemAdapter
 * }
 */
function streamWriteTestFilesystem(): array
{
    $mapping = LogicalDiskMapping::fromArray(
        logicalDisk: 'stream-writes',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'stream-primary',
            'fallback' => 'stream-fallback',
            'automatic_failover' => true,
        ],
    );
    $preferred = new FaultingFilesystemAdapter;
    $fallback = new FaultingFilesystemAdapter;
    $states = app(StorageStateManager::class);
    $states->initialize($mapping);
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
    );

    return [
        'filesystem' => new ResilientFilesystemAdapter(coordinator: $coordinator, spool: $spool),
        'preferred' => $preferred,
        'fallback' => $fallback,
    ];
}

it('writes a caller-owned non-seekable stream synchronously to both backends', function (): void {
    // Arrange
    $context = streamWriteTestFilesystem();
    $contents = "streamed\0bytes";
    [$reader, $writer] = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
    fwrite($writer, $contents);
    fclose($writer);

    // Act
    $context['filesystem']->writeStream('uploads/payload.bin', $reader, new Config);
    $object = ObjectState::query()->where('path', 'uploads/payload.bin')->firstOrFail();
    $operation = ReplicationOperation::query()->where('path', 'uploads/payload.bin')->firstOrFail();

    // Assert
    expect(stream_get_meta_data($reader)['seekable'])->toBeFalse()
        ->and(is_resource($reader))->toBeTrue()
        ->and($context['preferred']->capturedWriteBytes('uploads/payload.bin'))->toBe([$contents])
        ->and($context['fallback']->capturedWriteBytes('uploads/payload.bin'))->toBe([$contents])
        ->and($context['preferred']->storedContents('uploads/payload.bin'))->toBe($contents)
        ->and($context['fallback']->storedContents('uploads/payload.bin'))->toBe($contents)
        ->and($object->desired_state)->toBe(DesiredObjectState::Present)
        ->and($object->checksum)->toBe(hash('sha256', $contents))
        ->and($operation->status)->toBe(ReplicationStatus::Completed)
        ->and(glob(config('resilient-storage.spool.path').'/*'))->toBe([]);

    fclose($reader);
});

it('accepts a stream at the exact configured maximum size', function (): void {
    // Arrange
    $context = streamWriteTestFilesystem();
    $contents = str_repeat('x', 16);
    $stream = fopen('php://temp', 'w+b');
    fwrite($stream, $contents);
    rewind($stream);

    // Act
    $context['filesystem']->writeStream('uploads/exact.bin', $stream, new Config);

    // Assert
    expect($context['preferred']->capturedWriteBytes('uploads/exact.bin'))->toBe([$contents])
        ->and($context['fallback']->capturedWriteBytes('uploads/exact.bin'))->toBe([$contents])
        ->and(ReplicationOperation::query()->where('path', 'uploads/exact.bin')->firstOrFail()->status)
        ->toBe(ReplicationStatus::Completed)
        ->and(is_resource($stream))->toBeTrue()
        ->and(glob(config('resilient-storage.spool.path').'/*'))->toBe([]);

    fclose($stream);
});

it('completes writes and closes replay streams regardless of adapter stream ownership', function (bool $preferredCloses, bool $fallbackCloses, bool $streamInput): void {
    // Arrange
    $context = streamWriteTestFilesystem();
    if ($preferredCloses) {
        $context['preferred']->closeWriteStreamsAfterUpload();
    }
    if ($fallbackCloses) {
        $context['fallback']->closeWriteStreamsAfterUpload();
    }
    $contents = "cover\0bytes";
    $path = 'uploads/ownership.bin';
    $caller = fopen('php://temp', 'w+b');
    fwrite($caller, $contents);
    rewind($caller);

    try {
        // Act
        if ($streamInput) {
            $context['filesystem']->writeStream($path, $caller, new Config);
        } else {
            $context['filesystem']->write($path, $contents, new Config);
        }

        // Assert
        expect($context['preferred']->storedContents($path))->toBe($contents)
            ->and($context['fallback']->storedContents($path))->toBe($contents)
            ->and(ReplicationOperation::query()->where('path', $path)->firstOrFail()->status)->toBe(ReplicationStatus::Completed)
            ->and(is_resource($caller))->toBeTrue()
            ->and(glob(config('resilient-storage.spool.path').'/*'))->toBe([]);
        foreach ([$context['preferred'], $context['fallback']] as $adapter) {
            expect($adapter->receivedWriteStreams())->toHaveCount(1)
                ->and(is_resource($adapter->receivedWriteStreams()[0]))->toBeFalse();
        }
    } finally {
        fclose($caller);
    }
})->with([
    'neither adapter closes' => [false, false],
    'preferred closes' => [true, false],
    'fallback closes' => [false, true],
    'both adapters close' => [true, true],
])->with(['string input' => false, 'stream input' => true]);

it('rejects an over-limit stream before mutation intent or physical writes', function (): void {
    // Arrange
    $context = streamWriteTestFilesystem();
    $stream = fopen('php://temp', 'w+b');
    fwrite($stream, str_repeat('x', 17));
    rewind($stream);

    // Act
    $write = fn () => $context['filesystem']->writeStream('uploads/too-large.bin', $stream, new Config);

    // Assert
    expect($write)->toThrow(RuntimeException::class, 'exceeds the configured maximum size')
        ->and(ObjectState::query()->count())->toBe(0)
        ->and(ReplicationOperation::query()->count())->toBe(0)
        ->and($context['preferred']->callCount())->toBe(0)
        ->and($context['fallback']->callCount())->toBe(0)
        ->and(is_resource($stream))->toBeTrue()
        ->and(glob(config('resilient-storage.spool.path').'/*'))->toBe([]);

    fclose($stream);
});

it('rejects an over-limit string before mutation intent or physical writes', function (): void {
    // Arrange
    $context = streamWriteTestFilesystem();

    // Act
    $write = fn () => $context['filesystem']->write('uploads/too-large.txt', str_repeat('x', 17), new Config);

    // Assert
    expect($write)->toThrow(InvalidArgumentException::class, 'exceeds the configured maximum size')
        ->and(ObjectState::query()->count())->toBe(0)
        ->and(ReplicationOperation::query()->count())->toBe(0)
        ->and($context['preferred']->callCount())->toBe(0)
        ->and($context['fallback']->callCount())->toBe(0)
        ->and(is_dir(config('resilient-storage.spool.path')))->toBeFalse();
});
