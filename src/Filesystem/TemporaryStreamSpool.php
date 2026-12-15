<?php

namespace Ephort\ResilientStorage\Filesystem;

use Carbon\CarbonImmutable;
use FilesystemIterator;
use InvalidArgumentException;
use RuntimeException;
use SplFileInfo;
use Throwable;

final class TemporaryStreamSpool
{
    private const CHUNK_SIZE = 8192;

    public function spool(mixed $stream): ReplayableContent
    {
        if (! is_resource($stream) || get_resource_type($stream) !== 'stream') {
            throw new InvalidArgumentException('The content stream must be an open stream resource.');
        }

        $path = config('resilient-storage.spool.path');
        $maximumSize = config('resilient-storage.spool.max_object_size');

        if (! is_string($path) || $path === '') {
            throw new InvalidArgumentException('The stream spool path must be a non-empty string.');
        }

        if (! is_int($maximumSize) || $maximumSize <= 0) {
            throw new InvalidArgumentException('The maximum spool object size must be a positive integer.');
        }

        $this->ensureDirectoryExists($path);
        $temporaryFile = @tempnam($path, 'resilient-');

        if ($temporaryFile === false || realpath(dirname($temporaryFile)) !== realpath($path)) {
            if (is_string($temporaryFile) && is_file($temporaryFile)) {
                @unlink($temporaryFile);
            }

            throw new RuntimeException("Unable to create a temporary content file in [{$path}].");
        }

        $output = @fopen($temporaryFile, 'wb');

        if ($output === false) {
            @unlink($temporaryFile);

            throw new RuntimeException("Unable to open temporary content file [{$temporaryFile}].");
        }

        try {
            $size = 0;
            $hash = hash_init('sha256');

            while (! feof($stream)) {
                $readLength = max(1, min(self::CHUNK_SIZE, $maximumSize - $size + 1));
                $chunk = fread($stream, $readLength);

                if ($chunk === false) {
                    throw new RuntimeException('Unable to read from the content stream.');
                }

                if ($chunk === '') {
                    if (feof($stream)) {
                        break;
                    }

                    throw new RuntimeException('The content stream returned no data before reaching EOF.');
                }

                $size += strlen($chunk);

                if ($size > $maximumSize) {
                    throw new RuntimeException("Content exceeds the configured maximum size of {$maximumSize} bytes.");
                }

                hash_update($hash, $chunk);
                $this->writeChunk($output, $chunk);
            }

            if (! fclose($output)) {
                throw new RuntimeException("Unable to close temporary content file [{$temporaryFile}].");
            }

            $output = null;

            return ReplayableContent::fromTemporaryFile(
                path: $temporaryFile,
                size: $size,
                checksum: hash_final($hash),
            );
        } catch (Throwable $exception) {
            if (is_resource($output)) {
                fclose($output);
            }

            @unlink($temporaryFile);

            throw $exception;
        }
    }

    private function ensureDirectoryExists(string $path): void
    {
        if (is_dir($path)) {
            return;
        }

        if (! @mkdir($path, 0755, true) && ! is_dir($path)) {
            throw new RuntimeException("Unable to create stream spool directory [{$path}].");
        }
    }

    public function pruneOlderThan(CarbonImmutable $cutoff): TemporaryFilePruneResult
    {
        $path = config('resilient-storage.spool.path');

        if (! is_string($path) || ! is_dir($path)) {
            return new TemporaryFilePruneResult(files: 0, bytes: 0, failures: 0);
        }

        $files = 0;
        $bytes = 0;
        $failures = 0;

        foreach (new FilesystemIterator($path, FilesystemIterator::SKIP_DOTS) as $file) {
            if (! $file instanceof SplFileInfo) {
                continue;
            }

            if (! $file->isFile() || $file->isLink() || ! str_starts_with($file->getFilename(), 'resilient-')) {
                continue;
            }

            if ($file->getMTime() > $cutoff->getTimestamp()) {
                continue;
            }

            $size = $file->getSize();

            if (@unlink($file->getPathname())) {
                $files++;
                $bytes += $size;
            } else {
                $failures++;
            }
        }

        return new TemporaryFilePruneResult(files: $files, bytes: $bytes, failures: $failures);
    }

    /** @param resource $stream */
    private function writeChunk($stream, string $chunk): void
    {
        $offset = 0;
        $length = strlen($chunk);

        while ($offset < $length) {
            $written = fwrite($stream, substr($chunk, $offset));

            if ($written === false || $written === 0) {
                throw new RuntimeException('Unable to write to the temporary content file.');
            }

            $offset += $written;
        }
    }
}
