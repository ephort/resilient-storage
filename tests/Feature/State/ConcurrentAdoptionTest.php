<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Database\DatabaseManager;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Queue;

it('admits only one concurrent adoption for the same disk and epoch across independent locks', function (): void {
    $database = app(DatabaseManager::class);
    if ($database->connection()->getDriverName() !== 'mysql') {
        $this->markTestSkipped('MySQL is required for concurrency tests.');
    }

    if (! function_exists('pcntl_fork') || ! function_exists('pcntl_alarm') || ! function_exists('posix_kill')) {
        $this->markTestSkipped('The pcntl and posix extensions are required for concurrent adoption.');
    }

    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'resilient-storage.database.connection' => $database->getDefaultConnection(),
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->migratePackageDatabase();
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->mock(FilesystemManager::class)->shouldNotReceive('build');
    $epoch = FailoverState::query()->sole()->epoch;

    // Drop the parent's PDO before forking. Each worker opens its own session before the gate.
    $database->purge();
    $workers = [];
    $results = [];

    try {
        for ($i = 0; $i < 2; $i++) {
            $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, 0);
            if ($pair === false) {
                throw new RuntimeException('Unable to create adoption worker socket.');
            }
            [$parent, $child] = $pair;
            $pid = pcntl_fork();
            if ($pid === -1) {
                fclose($parent);
                fclose($child);
                throw new RuntimeException('Unable to fork adoption worker.');
            }

            if ($pid === 0) {
                pcntl_alarm(20);
                fclose($parent);
                foreach ($workers as $socket) {
                    fclose($socket);
                }

                try {
                    $database->connection()->getPdo();
                    $coordinator = app(AdoptionCoordinator::class);
                    stream_set_timeout($child, 10);
                    fwrite($child, "ready\n");
                    if (fgets($child) !== "go\n") {
                        throw new RuntimeException('Adoption gate did not open.');
                    }

                    try {
                        $result = $coordinator->start('documents', $epoch)->uuid;
                    } catch (RuntimeException $exception) {
                        // Database errors (including deadlocks) must not count as a rejected start.
                        if ($exception::class !== RuntimeException::class) {
                            throw $exception;
                        }
                        $result = 'rejected';
                    }

                    fwrite($child, $result."\n");
                    $exitCode = 0;
                } catch (Throwable $exception) {
                    fwrite($child, 'Unexpected '.$exception::class."\n");
                    $exitCode = 1;
                }

                fclose($child);
                $database->disconnect();
                exit($exitCode);
            }

            fclose($child);
            stream_set_timeout($parent, 10);
            $workers[$pid] = $parent;
        }

        foreach ($workers as $socket) {
            expect(fgets($socket))->toBe("ready\n");
        }
        foreach ($workers as $socket) {
            expect(fwrite($socket, "go\n"))->toBe(3);
        }
        foreach ($workers as $pid => $socket) {
            $result = fgets($socket);
            expect($result)->not->toBeFalse();
            $results[] = trim($result);
            $deadline = microtime(true) + 5;
            while (($waited = pcntl_waitpid($pid, $status, WNOHANG)) === 0) {
                if (microtime(true) >= $deadline) {
                    throw new RuntimeException("Adoption worker [{$pid}] did not exit.");
                }
                usleep(1_000);
            }
            fclose($socket);
            unset($workers[$pid]);
            expect($waited)->toBe($pid)
                ->and(pcntl_wifexited($status))->toBeTrue()
                ->and(pcntl_wexitstatus($status))->toBe(0);
        }
    } finally {
        foreach ($workers as $pid => $socket) {
            if (pcntl_waitpid($pid, $status, WNOHANG) === 0) {
                posix_kill($pid, SIGKILL);
                pcntl_waitpid($pid, $status);
            }
            fclose($socket);
        }
        $database->purge();
    }

    $adoption = Adoption::query()->sole();
    $state = FailoverState::query()->sole();
    expect($results)->toEqualCanonicalizing([$adoption->uuid, 'rejected'])
        ->and($adoption->logical_disk)->toBe('documents')
        ->and($state->adoption_uuid)->toBe($adoption->uuid)
        ->and($state->epoch)->toBe($adoption->epoch)
        ->and($state->fallback_ready)->toBeFalse();
});
