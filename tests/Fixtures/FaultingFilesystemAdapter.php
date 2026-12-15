<?php

declare(strict_types=1);

namespace Ephort\ResilientStorage\Tests\Fixtures;

use InvalidArgumentException;
use League\Flysystem\Config;
use League\Flysystem\FileAttributes;
use League\Flysystem\FilesystemAdapter;
use League\Flysystem\InMemory\InMemoryFilesystemAdapter;
use League\Flysystem\StorageAttributes;
use League\Flysystem\Visibility;
use RuntimeException;
use Throwable;

final class FaultingFilesystemAdapter implements FilesystemAdapter
{
    public const FILE_EXISTS = 'fileExists';

    public const DIRECTORY_EXISTS = 'directoryExists';

    public const WRITE = 'write';

    public const WRITE_STREAM = 'writeStream';

    public const READ = 'read';

    public const READ_STREAM = 'readStream';

    public const DELETE = 'delete';

    public const DELETE_DIRECTORY = 'deleteDirectory';

    public const CREATE_DIRECTORY = 'createDirectory';

    public const SET_VISIBILITY = 'setVisibility';

    public const VISIBILITY = 'visibility';

    public const MIME_TYPE = 'mimeType';

    public const LAST_MODIFIED = 'lastModified';

    public const FILE_SIZE = 'fileSize';

    public const LIST_CONTENTS = 'listContents';

    public const MOVE = 'move';

    public const COPY = 'copy';

    /** @var array<string, list<Throwable>> */
    private array $failures = [];

    /**
     * @var list<array{
     *     operation: string,
     *     path: string,
     *     destination: string|null,
     *     deep: bool|null,
     *     config: array<string, mixed>|null
     * }>
     */
    private array $calls = [];

    /**
     * @var list<array{
     *     operation: 'write'|'writeStream',
     *     path: string,
     *     contents: string,
     *     config: array<string, mixed>
     * }>
     */
    private array $writeAttempts = [];

    /** @var array<string, string> */
    private array $mimeTypes = [];

    private bool $closeWriteStreams = false;

    /** @var list<resource|closed-resource> */
    private array $receivedWriteStreams = [];

    private readonly InMemoryFilesystemAdapter $adapter;

    public function __construct(string $defaultVisibility = Visibility::PUBLIC)
    {
        $this->adapter = new InMemoryFilesystemAdapter($defaultVisibility);
    }

    public function seedFile(
        string $path,
        string $contents,
        string $visibility = Visibility::PUBLIC,
        ?string $mimeType = null,
    ): self {
        $options = [Config::OPTION_VISIBILITY => $visibility];

        $this->adapter->write($path, $contents, new Config($options));
        $path = $this->normalizePath($path);

        if ($mimeType === null) {
            unset($this->mimeTypes[$path]);
        } else {
            $this->mimeTypes[$path] = $mimeType;
        }

        return $this;
    }

    public function queueFailure(string $operation, Throwable $failure): self
    {
        $this->assertOperation($operation);
        $this->failures[$operation][] = $failure;

        return $this;
    }

    public function failNext(string $operation, Throwable $failure): self
    {
        return $this->queueFailure($operation, $failure);
    }

    public function queueFailures(string $operation, Throwable ...$failures): self
    {
        foreach ($failures as $failure) {
            $this->queueFailure(operation: $operation, failure: $failure);
        }

        return $this;
    }

    /**
     * @return list<array{
     *     operation: string,
     *     path: string,
     *     destination: string|null,
     *     deep: bool|null,
     *     config: array<string, mixed>|null
     * }>
     */
    public function calls(): array
    {
        return $this->calls;
    }

    /** @return list<string> */
    public function operationOrder(): array
    {
        return array_column($this->calls, 'operation');
    }

    public function callCount(?string $operation = null, ?string $path = null): int
    {
        if ($operation !== null) {
            $this->assertOperation($operation);
        }

        return count(array_filter(
            $this->calls,
            static fn (array $call): bool => ($operation === null || $call['operation'] === $operation)
                && ($path === null || $call['path'] === ltrim($path, '/')),
        ));
    }

    /**
     * @return list<array{
     *     operation: 'write'|'writeStream',
     *     path: string,
     *     contents: string,
     *     config: array<string, mixed>
     * }>
     */
    public function writeAttempts(): array
    {
        return $this->writeAttempts;
    }

    /** @return list<string> */
    public function capturedWriteBytes(?string $path = null): array
    {
        return array_values(array_map(
            static fn (array $attempt): string => $attempt['contents'],
            array_filter(
                $this->writeAttempts,
                static fn (array $attempt): bool => $path === null || $attempt['path'] === ltrim($path, '/'),
            ),
        ));
    }

    /** @return list<array<string, mixed>> */
    public function capturedWriteConfigs(?string $path = null): array
    {
        return array_values(array_map(
            static fn (array $attempt): array => $attempt['config'],
            array_filter(
                $this->writeAttempts,
                static fn (array $attempt): bool => $path === null || $attempt['path'] === ltrim($path, '/'),
            ),
        ));
    }

    public function remainingFailureCount(?string $operation = null): int
    {
        if ($operation !== null) {
            $this->assertOperation($operation);

            return count($this->failures[$operation] ?? []);
        }

        return array_sum(array_map('count', $this->failures));
    }

    public function storedContents(string $path): string
    {
        return $this->adapter->read($path);
    }

    public function closeWriteStreamsAfterUpload(): self
    {
        $this->closeWriteStreams = true;

        return $this;
    }

    /** @return list<resource|closed-resource> */
    public function receivedWriteStreams(): array
    {
        return $this->receivedWriteStreams;
    }

    public function storedLastModified(string $path): int
    {
        return $this->adapter->lastModified($path)->lastModified();
    }

    /** @return list<string> */
    public function storedPaths(): array
    {
        $paths = [];

        foreach ($this->adapter->listContents('', true) as $attributes) {
            if ($attributes->isFile()) {
                $paths[] = $attributes->path();
            }
        }

        return $paths;
    }

    public function resetRecordings(): self
    {
        $this->calls = [];
        $this->writeAttempts = [];
        $this->receivedWriteStreams = [];

        return $this;
    }

    public function clearFailures(): self
    {
        $this->failures = [];

        return $this;
    }

    public function reset(): self
    {
        $this->adapter->deleteEverything();
        $this->mimeTypes = [];

        return $this->resetRecordings()->clearFailures();
    }

    public function fileExists(string $path): bool
    {
        $this->record(operation: self::FILE_EXISTS, path: $path);
        $this->throwQueuedFailure(self::FILE_EXISTS);

        return $this->adapter->fileExists($path);
    }

    public function directoryExists(string $path): bool
    {
        $this->record(operation: self::DIRECTORY_EXISTS, path: $path);
        $this->throwQueuedFailure(self::DIRECTORY_EXISTS);

        return $this->adapter->directoryExists($path);
    }

    public function write(string $path, string $contents, Config $config): void
    {
        $this->record(operation: self::WRITE, path: $path, config: $config);
        $this->captureWrite(operation: self::WRITE, path: $path, contents: $contents, config: $config);
        $this->throwQueuedFailure(self::WRITE);

        $this->adapter->write($path, $contents, $config);
        unset($this->mimeTypes[$this->normalizePath($path)]);
    }

    public function writeStream(string $path, $contents, Config $config): void
    {
        if (! is_resource($contents)) {
            throw new InvalidArgumentException('The write stream must be a resource.');
        }

        $this->receivedWriteStreams[] = $contents;
        $bytes = stream_get_contents($contents);

        if ($bytes === false) {
            throw new RuntimeException('Unable to read the supplied write stream.');
        }

        $this->record(operation: self::WRITE_STREAM, path: $path, config: $config);
        $this->captureWrite(operation: self::WRITE_STREAM, path: $path, contents: $bytes, config: $config);
        $this->throwQueuedFailure(self::WRITE_STREAM);

        $stream = fopen('php://temp', 'w+b');

        if ($stream === false) {
            throw new RuntimeException('Unable to create an in-memory stream.');
        }

        try {
            fwrite($stream, $bytes);
            rewind($stream);
            $this->adapter->writeStream($path, $stream, $config);
            unset($this->mimeTypes[$this->normalizePath($path)]);
        } finally {
            fclose($stream);

            if ($this->closeWriteStreams) {
                fclose($contents);
            }
        }
    }

    public function read(string $path): string
    {
        $this->record(operation: self::READ, path: $path);
        $this->throwQueuedFailure(self::READ);

        return $this->adapter->read($path);
    }

    public function readStream(string $path)
    {
        $this->record(operation: self::READ_STREAM, path: $path);
        $this->throwQueuedFailure(self::READ_STREAM);

        return $this->adapter->readStream($path);
    }

    public function delete(string $path): void
    {
        $this->record(operation: self::DELETE, path: $path);
        $this->throwQueuedFailure(self::DELETE);

        $this->adapter->delete($path);
        unset($this->mimeTypes[$this->normalizePath($path)]);
    }

    public function deleteDirectory(string $path): void
    {
        $this->record(operation: self::DELETE_DIRECTORY, path: $path);
        $this->throwQueuedFailure(self::DELETE_DIRECTORY);

        $this->adapter->deleteDirectory($path);
        $prefix = rtrim($this->normalizePath($path), '/').'/';

        foreach (array_keys($this->mimeTypes) as $filePath) {
            if (str_starts_with($filePath, $prefix)) {
                unset($this->mimeTypes[$filePath]);
            }
        }
    }

    public function createDirectory(string $path, Config $config): void
    {
        $this->record(operation: self::CREATE_DIRECTORY, path: $path, config: $config);
        $this->throwQueuedFailure(self::CREATE_DIRECTORY);

        $this->adapter->createDirectory($path, $config);
    }

    public function setVisibility(string $path, string $visibility): void
    {
        $this->record(operation: self::SET_VISIBILITY, path: $path);
        $this->throwQueuedFailure(self::SET_VISIBILITY);

        $this->adapter->setVisibility($path, $visibility);
    }

    public function visibility(string $path): FileAttributes
    {
        $this->record(operation: self::VISIBILITY, path: $path);
        $this->throwQueuedFailure(self::VISIBILITY);

        return $this->adapter->visibility($path);
    }

    public function mimeType(string $path): FileAttributes
    {
        $this->record(operation: self::MIME_TYPE, path: $path);
        $this->throwQueuedFailure(self::MIME_TYPE);

        $normalizedPath = $this->normalizePath($path);

        if (isset($this->mimeTypes[$normalizedPath])) {
            return new FileAttributes($normalizedPath, null, null, null, $this->mimeTypes[$normalizedPath]);
        }

        return $this->adapter->mimeType($path);
    }

    public function lastModified(string $path): FileAttributes
    {
        $this->record(operation: self::LAST_MODIFIED, path: $path);
        $this->throwQueuedFailure(self::LAST_MODIFIED);

        return $this->adapter->lastModified($path);
    }

    public function fileSize(string $path): FileAttributes
    {
        $this->record(operation: self::FILE_SIZE, path: $path);
        $this->throwQueuedFailure(self::FILE_SIZE);

        return $this->adapter->fileSize($path);
    }

    /** @return iterable<StorageAttributes> */
    public function listContents(string $path, bool $deep): iterable
    {
        $this->record(operation: self::LIST_CONTENTS, path: $path, deep: $deep);
        $this->throwQueuedFailure(self::LIST_CONTENTS);

        return $this->adapter->listContents($path, $deep);
    }

    public function move(string $source, string $destination, Config $config): void
    {
        $this->record(operation: self::MOVE, path: $source, destination: $destination, config: $config);
        $this->throwQueuedFailure(self::MOVE);

        $this->adapter->move($source, $destination, $config);
        $source = $this->normalizePath($source);
        $destination = $this->normalizePath($destination);

        if (isset($this->mimeTypes[$source])) {
            $this->mimeTypes[$destination] = $this->mimeTypes[$source];
        } else {
            unset($this->mimeTypes[$destination]);
        }

        if ($source !== $destination) {
            unset($this->mimeTypes[$source]);
        }
    }

    public function copy(string $source, string $destination, Config $config): void
    {
        $this->record(operation: self::COPY, path: $source, destination: $destination, config: $config);
        $this->throwQueuedFailure(self::COPY);

        $this->adapter->copy($source, $destination, $config);
        $source = $this->normalizePath($source);
        $destination = $this->normalizePath($destination);

        if (isset($this->mimeTypes[$source])) {
            $this->mimeTypes[$destination] = $this->mimeTypes[$source];
        } else {
            unset($this->mimeTypes[$destination]);
        }
    }

    private function record(
        string $operation,
        string $path,
        ?string $destination = null,
        ?bool $deep = null,
        ?Config $config = null,
    ): void {
        $this->calls[] = [
            'operation' => $operation,
            'path' => $this->normalizePath($path),
            'destination' => $destination === null ? null : $this->normalizePath($destination),
            'deep' => $deep,
            'config' => $config?->toArray(),
        ];
    }

    /** @param 'write'|'writeStream' $operation */
    private function captureWrite(string $operation, string $path, string $contents, Config $config): void
    {
        $this->writeAttempts[] = [
            'operation' => $operation,
            'path' => $this->normalizePath($path),
            'contents' => $contents,
            'config' => $config->toArray(),
        ];
    }

    private function throwQueuedFailure(string $operation): void
    {
        $queue = $this->failures[$operation] ?? [];
        $failure = array_shift($queue);

        if ($queue === []) {
            unset($this->failures[$operation]);
        } else {
            $this->failures[$operation] = $queue;
        }

        if ($failure !== null) {
            throw $failure;
        }
    }

    private function assertOperation(string $operation): void
    {
        if (! in_array($operation, self::operations(), true)) {
            throw new InvalidArgumentException("Unknown filesystem operation [{$operation}].");
        }
    }

    /** @return list<string> */
    private static function operations(): array
    {
        return [
            self::FILE_EXISTS,
            self::DIRECTORY_EXISTS,
            self::WRITE,
            self::WRITE_STREAM,
            self::READ,
            self::READ_STREAM,
            self::DELETE,
            self::DELETE_DIRECTORY,
            self::CREATE_DIRECTORY,
            self::SET_VISIBILITY,
            self::VISIBILITY,
            self::MIME_TYPE,
            self::LAST_MODIFIED,
            self::FILE_SIZE,
            self::LIST_CONTENTS,
            self::MOVE,
            self::COPY,
        ];
    }

    private function normalizePath(string $path): string
    {
        return ltrim($path, '/');
    }
}
