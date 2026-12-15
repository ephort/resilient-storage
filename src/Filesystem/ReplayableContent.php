<?php

namespace Ephort\ResilientStorage\Filesystem;

use RuntimeException;

final class ReplayableContent
{
    private function __construct(
        private readonly ?string $content,
        private ?string $temporaryFile,
        private readonly int $size,
        private readonly string $checksum,
    ) {}

    public function __destruct()
    {
        try {
            $this->cleanup();
        } catch (RuntimeException) {
            // Destructors cannot report cleanup failures safely.
        }
    }

    public static function fromString(string $content): self
    {
        return new self(
            content: $content,
            temporaryFile: null,
            size: strlen($content),
            checksum: hash('sha256', $content),
        );
    }

    public static function fromTemporaryFile(string $path, int $size, string $checksum): self
    {
        if ($path === '' || ! is_file($path)) {
            throw new RuntimeException("Temporary content file [{$path}] does not exist.");
        }

        if ($size < 0) {
            throw new RuntimeException('Replayable content size cannot be negative.');
        }

        return new self(
            content: null,
            temporaryFile: $path,
            size: $size,
            checksum: $checksum,
        );
    }

    public function size(): int
    {
        return $this->size;
    }

    public function checksum(): string
    {
        return $this->checksum;
    }

    /** @return resource */
    public function openStream()
    {
        if ($this->content !== null) {
            $stream = fopen('php://temp', 'w+b');

            if ($stream === false) {
                throw new RuntimeException('Unable to open a temporary stream for replayable content.');
            }

            try {
                $this->writeToStream($stream, $this->content);

                if (! rewind($stream)) {
                    throw new RuntimeException('Unable to rewind replayable content.');
                }
            } catch (RuntimeException $exception) {
                fclose($stream);

                throw $exception;
            }

            return $stream;
        }

        if ($this->temporaryFile === null) {
            throw new RuntimeException('Replayable content has already been cleaned up.');
        }

        $stream = @fopen($this->temporaryFile, 'rb');

        if ($stream === false) {
            throw new RuntimeException("Unable to open temporary content file [{$this->temporaryFile}].");
        }

        return $stream;
    }

    public function cleanup(): void
    {
        if ($this->temporaryFile === null) {
            return;
        }

        $path = $this->temporaryFile;

        if (is_file($path) && ! @unlink($path)) {
            throw new RuntimeException("Unable to remove temporary content file [{$path}].");
        }

        $this->temporaryFile = null;
    }

    /** @param resource $stream */
    private function writeToStream($stream, string $content): void
    {
        $offset = 0;
        $length = strlen($content);

        while ($offset < $length) {
            $written = fwrite($stream, substr($content, $offset));

            if ($written === false || $written === 0) {
                throw new RuntimeException('Unable to write replayable content to a temporary stream.');
            }

            $offset += $written;
        }
    }
}
