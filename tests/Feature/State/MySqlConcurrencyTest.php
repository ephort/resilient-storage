<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationAdmission;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\StorageMutation;
use Illuminate\Database\DatabaseManager;

beforeEach(function (): void {
    if (! function_exists('pcntl_fork')) {
        $this->markTestSkipped('The pcntl extension is required for MySQL concurrency tests.');
    }

    if (app(DatabaseManager::class)->connection()->getDriverName() !== 'mysql') {
        $this->markTestSkipped('MySQL is required for concurrency tests.');
    }

    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.locks.ttl_seconds' => 90,
        'resilient-storage.timeouts.process' => 30,
        'resilient-storage.timeouts.lease' => 60,
    ]);

    $this->migratePackageDatabase();
});

function mysqlConcurrencyMapping(): LogicalDiskMapping
{
    return LogicalDiskMapping::fromArray(
        logicalDisk: 'documents',
        configuration: [
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    );
}

/**
 * @param  Closure(int): mixed  $action
 * @return list<mixed>
 */
function runMysqlConcurrencyWorkers(int $workerCount, Closure $action): array
{
    $directory = sys_get_temp_dir().'/resilient-storage-concurrency-'.bin2hex(random_bytes(8));

    if (! mkdir($directory, 0700)) {
        throw new RuntimeException("Unable to create concurrency IPC directory [{$directory}].");
    }

    $database = app(DatabaseManager::class);
    $database->disconnect();
    $gate = $directory.'/gate';
    $pids = [];
    $waitedFor = [];

    try {
        for ($worker = 0; $worker < $workerCount; $worker++) {
            $pid = pcntl_fork();

            if ($pid === -1) {
                throw new RuntimeException("Unable to fork concurrency worker [{$worker}].");
            }

            if ($pid === 0) {
                pcntl_alarm(30);
                $ready = $directory."/ready-{$worker}";
                $result = $directory."/result-{$worker}.json";
                $temporaryResult = $result.'.tmp';

                try {
                    if (file_put_contents($ready, 'ready', LOCK_EX) === false) {
                        throw new RuntimeException('Unable to signal worker readiness.');
                    }

                    $deadline = microtime(true) + 10;

                    while (! is_file($gate)) {
                        if (microtime(true) >= $deadline) {
                            throw new RuntimeException('Timed out waiting for the concurrency gate.');
                        }

                        usleep(1_000);
                    }

                    $database->purge();
                    $database->reconnect();
                    $payload = ['ok' => true, 'value' => $action($worker)];
                    $exitCode = 0;
                } catch (Throwable $exception) {
                    $payload = [
                        'ok' => false,
                        'exception' => $exception::class,
                        'message' => $exception->getMessage(),
                    ];
                    $exitCode = 1;
                }

                try {
                    file_put_contents($temporaryResult, json_encode($payload, JSON_THROW_ON_ERROR), LOCK_EX);
                    rename($temporaryResult, $result);
                } catch (Throwable) {
                    file_put_contents($result, '{"ok":false,"message":"Unable to encode child result."}', LOCK_EX);
                    $exitCode = 1;
                }

                $database->disconnect();
                exit($exitCode);
            }

            $pids[$worker] = $pid;
        }

        $readyDeadline = microtime(true) + 10;

        while (true) {
            $allReady = true;

            for ($worker = 0; $worker < $workerCount; $worker++) {
                if (! is_file($directory."/ready-{$worker}")) {
                    $allReady = false;
                    break;
                }
            }

            if ($allReady) {
                break;
            }

            if (microtime(true) >= $readyDeadline) {
                throw new RuntimeException('Timed out waiting for concurrency workers to become ready.');
            }

            usleep(1_000);
        }

        if (file_put_contents($gate, 'go', LOCK_EX) === false) {
            throw new RuntimeException('Unable to release the concurrency workers.');
        }

        foreach ($pids as $worker => $pid) {
            $waitResult = pcntl_waitpid($pid, $status);
            $waitedFor[$pid] = true;

            if ($waitResult !== $pid || ! pcntl_wifexited($status)) {
                throw new RuntimeException("Concurrency worker [{$worker}] did not exit normally.");
            }
        }

        $database->purge();
        $database->reconnect();
        $values = [];

        for ($worker = 0; $worker < $workerCount; $worker++) {
            $resultPath = $directory."/result-{$worker}.json";
            $contents = is_file($resultPath) ? file_get_contents($resultPath) : false;

            if ($contents === false) {
                throw new RuntimeException("Concurrency worker [{$worker}] produced no result.");
            }

            $result = json_decode($contents, true, flags: JSON_THROW_ON_ERROR);

            if (($result['ok'] ?? false) !== true) {
                $exception = $result['exception'] ?? 'unknown exception';
                $message = $result['message'] ?? 'no message';

                throw new RuntimeException("Concurrency worker [{$worker}] failed with {$exception}: {$message}");
            }

            $values[] = $result['value'];
        }

        return $values;
    } finally {
        foreach ($pids as $pid) {
            if (isset($waitedFor[$pid])) {
                continue;
            }

            $waitResult = pcntl_waitpid($pid, $status, WNOHANG);

            if ($waitResult === 0 && function_exists('posix_kill')) {
                posix_kill($pid, SIGKILL);
                pcntl_waitpid($pid, $status);
            } elseif ($waitResult === 0) {
                pcntl_waitpid($pid, $status);
            }
        }

        $database->purge();
        $database->reconnect();
        @unlink($gate);

        for ($worker = 0; $worker < $workerCount; $worker++) {
            @unlink($directory."/ready-{$worker}");
            @unlink($directory."/result-{$worker}.json.tmp");
            @unlink($directory."/result-{$worker}.json");
        }

        @rmdir($directory);
    }
}

it('preserves a delete committed just before reconciliation locks the object', function (): void {
    // Arrange
    $mapping = mysqlConcurrencyMapping();
    app(StorageStateManager::class)->initialize($mapping);
    $at = CarbonImmutable::now();
    $outbox = app(ReplicationOutbox::class);
    $prepare = fn (ReplicationOperationType $type) => $outbox->withPreparedMutation(
        mapping: $mapping, path: 'race.txt', type: $type,
        checksum: $type === ReplicationOperationType::Copy ? str_repeat('a', 64) : null,
        objectMetadata: [], at: $at, callback: fn (StorageMutation $mutation) => $mutation,
    );
    $copy = $prepare(ReplicationOperationType::Copy);
    $db = app(DatabaseManager::class);
    config()->set('database.connections.concurrent_delete', $db->connection()->getConfig());
    $delete = null;
    $db->connection()->beforeExecuting(function (string $sql) use ($prepare, &$delete): void {
        if ($delete !== null || ! str_contains($sql, (new ObjectState)->getTable()) || ! str_contains($sql, 'for update')) {
            return;
        }
        $original = config('resilient-storage.database.connection');
        config()->set('resilient-storage.database.connection', 'concurrent_delete');
        try {
            $delete = $prepare(ReplicationOperationType::Delete);
        } finally {
            config()->set('resilient-storage.database.connection', $original);
        }
    });

    // Act
    $outbox->markAuthoritativeApplied(uuid: $copy->operationUuid, mapping: $mapping, backend: $mapping->preferredBackend, at: $at);

    // Assert
    expect($outbox->isTombstoned('documents', 'race.txt'))->toBeTrue()
        ->and(ObjectState::query()->sole()->latest_operation_uuid)->toBe($delete->operationUuid)
        ->and(ReplicationOperation::findOrFail($copy->operationUuid)->status)->toBe(ReplicationStatus::Superseded);
});

it('shares catch-up slots across competing sweepers and workers on distinct paths', function (): void {
    // Arrange
    $mapping = mysqlConcurrencyMapping();
    app(StorageStateManager::class)->initialize($mapping);
    $at = CarbonImmutable::parse('2026-09-10 10:00:00');
    setStorageTestNow($at);
    $outbox = app(ReplicationOutbox::class);
    $ids = [];
    foreach (range(1, 6) as $index) {
        $mutation = $outbox->withPreparedMutation(
            mapping: $mapping, path: "parallel/{$index}", type: ReplicationOperationType::Copy,
            checksum: str_repeat('b', 64), objectMetadata: [], at: $at,
            callback: fn (StorageMutation $mutation) => $mutation,
        );
        $ids[] = $uuid = $mutation->operationUuid;
        $outbox->markAuthoritativeApplied(uuid: $uuid, mapping: $mapping, backend: $mapping->preferredBackend, at: $at);
        $outbox->markPending(uuid: $uuid, sanitizedError: null, availableAt: $at);
    }
    FailoverState::query()->update([
        'fallback_catch_up_limit' => 2, 'fallback_last_probe_at' => $at,
        'fallback_stable_since' => $at->subMinutes(5), 'fallback_probe_successes' => 6,
    ]);

    // Act: even old deliveries without reservations must obey the execution ceiling.
    $reservations = runMysqlConcurrencyWorkers(workerCount: 6, action: fn (int $worker) => ReplicationAdmission::reserve($ids[$worker], $at));
    $claims = runMysqlConcurrencyWorkers(workerCount: 6, action: fn (int $worker) => app(ReplicationOutbox::class)->claim($ids[$worker], $at) !== null);

    // Assert
    expect(array_filter($reservations))->toHaveCount(2)
        ->and(array_filter($claims))->toHaveCount(2)
        ->and(ReplicationOperation::query()->sum('attempts'))->toEqual(2)
        ->and($outbox->dispatchableUuids($at, 10))->toBe([]);
});

it('applies one concurrent failover for the same expected epoch', function (): void {
    // Arrange
    $manager = app(StorageStateManager::class);
    $mapping = mysqlConcurrencyMapping();
    $manager->initialize($mapping);
    $ready = $manager->setFallbackReady(mapping: $mapping, expectedEpoch: 1, ready: true);

    // Act
    $results = runMysqlConcurrencyWorkers(workerCount: 4, action: function () use ($mapping, $ready): array {
        $result = app(StorageStateManager::class)->failOver(mapping: $mapping, expectedEpoch: $ready->state->epoch);

        return ['outcome' => $result->outcome->value, 'epoch' => $result->state->epoch];
    });
    $state = app(StorageStateManager::class)->current('documents');
    $outcomes = array_column($results, 'outcome');

    // Assert
    expect(array_count_values($outcomes)[StateTransitionOutcome::Applied->value] ?? 0)->toBe(1)
        ->and(array_count_values($outcomes)[StateTransitionOutcome::StaleEpoch->value] ?? 0)->toBe(3)
        ->and(array_unique(array_column($results, 'epoch')))->toBe([3])
        ->and($state->activeBackend)->toBe('documents-fallback')
        ->and($state->epoch)->toBe(3);
});

it('allocates unique monotonic generations for concurrent same-path mutations', function (): void {
    // Arrange
    $manager = app(StorageStateManager::class);
    $mapping = mysqlConcurrencyMapping();
    $manager->initialize($mapping);
    $path = 'concurrency/shared-object.txt';
    $workerCount = 6;

    // Act
    $generations = runMysqlConcurrencyWorkers(workerCount: $workerCount, action: function (int $worker) use ($mapping, $path): int {
        return app(ReplicationOutbox::class)->withPreparedMutation(
            mapping: $mapping,
            path: $path,
            type: ReplicationOperationType::Copy,
            checksum: hash('sha256', "worker-{$worker}"),
            objectMetadata: ['worker' => $worker],
            at: CarbonImmutable::parse('2026-09-10 10:00:00')->addSeconds($worker),
            callback: fn (StorageMutation $mutation): int => $mutation->generation,
        );
    });
    sort($generations);
    $persistedGenerations = ReplicationOperation::query()
        ->where('logical_disk', 'documents')
        ->where('path', $path)
        ->orderBy('generation')
        ->pluck('generation')
        ->all();
    $object = ObjectState::query()->where('logical_disk', 'documents')->where('path', $path)->firstOrFail();

    // Assert
    expect($generations)->toBe(range(1, $workerCount))
        ->and($persistedGenerations)->toBe(range(1, $workerCount))
        ->and($object->generation)->toBe($workerCount)
        ->and(ReplicationOperation::query()->findOrFail($object->latest_operation_uuid)->generation)->toBe($workerCount);
});

it('grants one concurrent claimant an unexpired lease', function (): void {
    // Arrange
    config()->set('resilient-storage.timeouts.lease', 60);
    $mapping = mysqlConcurrencyMapping();
    app(StorageStateManager::class)->initialize($mapping);
    $preparedAt = CarbonImmutable::parse('2026-09-10 10:00:00');
    $outbox = app(ReplicationOutbox::class);
    $mutation = $outbox->withPreparedMutation(
        mapping: $mapping,
        path: 'concurrency/claim.txt',
        type: ReplicationOperationType::Copy,
        checksum: str_repeat('a', 64),
        objectMetadata: [],
        at: $preparedAt,
        callback: fn (StorageMutation $mutation): StorageMutation => $mutation,
    );
    $outbox->markAuthoritativeApplied(
        uuid: $mutation->operationUuid,
        mapping: $mapping,
        backend: 'documents-primary',
        at: $preparedAt,
    );
    $outbox->markPending(uuid: $mutation->operationUuid, sanitizedError: null, availableAt: $preparedAt);
    $claimedAt = $preparedAt->addMinute();

    // Act
    $claims = runMysqlConcurrencyWorkers(workerCount: 5, action: function () use ($mutation, $claimedAt): ?array {
        $lease = app(ReplicationOutbox::class)->claim($mutation->operationUuid, $claimedAt);

        return $lease === null ? null : [
            'token' => $lease->token,
            'expires_at' => $lease->expiresAt->toISOString(),
        ];
    });
    $winners = array_values(array_filter($claims));
    $operation = ReplicationOperation::query()->findOrFail($mutation->operationUuid);

    // Assert
    expect($winners)->toHaveCount(1)
        ->and($operation->status)->toBe(ReplicationStatus::Processing)
        ->and($operation->attempts)->toBe(1)
        ->and($operation->lease_token)->toBe($winners[0]['token'])
        ->and($operation->lease_expires_at?->isAfter($claimedAt))->toBeTrue()
        ->and($operation->lease_expires_at?->toISOString())->toBe($winners[0]['expires_at']);
});
