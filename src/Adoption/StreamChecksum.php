<?php

namespace Ephort\ResilientStorage\Adoption;

use Psr\Http\Message\StreamInterface;
use RuntimeException;
use Throwable;

final class StreamChecksum
{
    private const CHUNK_BYTES = 65536;

    public function sha256(StreamInterface $body, int $expectedBytes, int $maxBytes): string
    {
        $incomplete = false;
        try {
            try {
                if ($expectedBytes < 0 || $expectedBytes > $maxBytes) {
                    throw new RuntimeException;
                }

                $hash = hash_init('sha256');
                $remaining = $expectedBytes;

                while ($remaining > 0) {
                    $length = min(self::CHUNK_BYTES, $remaining);
                    $incomplete = true;
                    $chunk = $body->read($length);
                    $bytes = strlen($chunk);
                    $incomplete = $bytes === 0;
                    if ($bytes === 0 || $bytes > $length) {
                        throw new RuntimeException;
                    }

                    hash_update($hash, $chunk);
                    $remaining -= $bytes;
                }

                // Some streams only report EOF after a read past the last byte.
                if (! $body->eof() && ! $this->probeEnd($body)) {
                    throw new RuntimeException;
                }

                return hash_final($hash);
            } finally {
                $body->close();
            }
        } catch (Throwable $failure) {
            throw new ReadFailure('Unable to verify object checksum.', $failure, $incomplete);
        }
    }

    private function probeEnd(StreamInterface $body): bool
    {
        return $body->read(1) === '' && $body->eof();
    }
}
