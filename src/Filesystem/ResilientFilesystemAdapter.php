<?php

namespace Ephort\ResilientStorage\Filesystem;

use InvalidArgumentException;
use League\Flysystem\Config;
use League\Flysystem\FileAttributes;
use League\Flysystem\FilesystemAdapter;
use League\Flysystem\StorageAttributes;
use RuntimeException;

final class ResilientFilesystemAdapter implements FilesystemAdapter
{
    public function __construct(
        private readonly StorageCoordinator $coordinator,
        private readonly TemporaryStreamSpool $spool,
        private readonly ?string $publicUrl = null,
    ) {}

    public function fileExists(string $path): bool
    {
        return $this->coordinator->fileExists($path);
    }

    public function directoryExists(string $path): bool
    {
        return $this->coordinator->directoryExists($path);
    }

    public function write(string $path, string $contents, Config $config): void
    {
        $maximumSize = $this->maximumObjectSize();

        if (strlen($contents) > $maximumSize) {
            throw new InvalidArgumentException("Content exceeds the configured maximum size of {$maximumSize} bytes.");
        }

        $this->coordinator->write($path, ReplayableContent::fromString($contents), $config);
    }

    public function writeStream(string $path, $contents, Config $config): void
    {
        $content = $this->spool->spool($contents);

        try {
            $this->coordinator->write($path, $content, $config);
        } finally {
            $content->cleanup();
        }
    }

    public function read(string $path): string
    {
        return $this->coordinator->read($path);
    }

    public function readStream(string $path)
    {
        return $this->coordinator->readStream($path);
    }

    public function delete(string $path): void
    {
        $this->coordinator->delete($path);
    }

    public function deleteDirectory(string $path): void
    {
        $this->coordinator->deleteDirectory($path);
    }

    public function createDirectory(string $path, Config $config): void
    {
        $this->coordinator->createDirectory($path, $config);
    }

    public function setVisibility(string $path, string $visibility): void
    {
        $this->coordinator->setVisibility($path, $visibility);
    }

    public function visibility(string $path): FileAttributes
    {
        return $this->coordinator->visibility($path);
    }

    public function mimeType(string $path): FileAttributes
    {
        return $this->coordinator->mimeType($path);
    }

    public function lastModified(string $path): FileAttributes
    {
        return $this->coordinator->lastModified($path);
    }

    public function fileSize(string $path): FileAttributes
    {
        return $this->coordinator->fileSize($path);
    }

    /** @return iterable<StorageAttributes> */
    public function listContents(string $path, bool $deep): iterable
    {
        return $this->coordinator->listContents($path, $deep);
    }

    public function move(string $source, string $destination, Config $config): void
    {
        $this->coordinator->move($source, $destination, $config);
    }

    public function copy(string $source, string $destination, Config $config): void
    {
        $this->coordinator->copy($source, $destination, $config);
    }

    public function getUrl(string $path): string
    {
        if ($this->publicUrl === null) {
            throw new RuntimeException('This resilient disk does not have a public URL configured.');
        }

        return rtrim($this->publicUrl, '/').'/'.ltrim($path, '/');
    }

    private function maximumObjectSize(): int
    {
        $maximumSize = config('resilient-storage.spool.max_object_size');

        if (! is_int($maximumSize) || $maximumSize <= 0) {
            throw new InvalidArgumentException('The maximum spool object size must be a positive integer.');
        }

        return $maximumSize;
    }
}
