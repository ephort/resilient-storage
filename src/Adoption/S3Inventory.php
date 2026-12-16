<?php

namespace Ephort\ResilientStorage\Adoption;

use Generator;
use RuntimeException;
use Throwable;

final class S3Inventory
{
    private const PAGE_SIZE = 500;

    private const FAILURE = 'Unable to list S3 inventory.';

    /**
     * @param  callable(array<string, mixed>): mixed  $listPage
     * @return Generator<string, ListedObject>
     */
    public function objects(callable $listPage, string $bucket, string $root): Generator
    {
        yield from $this->listing($listPage, $bucket, $root, null, self::PAGE_SIZE, false);
    }

    /**
     * Resume after a raw relative path. Only an empty page confirms completion.
     *
     * @param  callable(array<string, mixed>): mixed  $listPage
     * @return list<array{path: string, object: ListedObject}>
     */
    public function page(callable $listPage, string $bucket, string $root, ?string $after, int $limit): array
    {
        if ($limit < 1 || $limit > self::PAGE_SIZE) {
            throw new \InvalidArgumentException('S3 inventory page limit must be between 1 and '.self::PAGE_SIZE.'.');
        }

        $entries = [];
        foreach ($this->listing($listPage, $bucket, $root, $after, $limit, true) as $path => $object) {
            $entries[] = ['path' => $path, 'object' => $object];
        }

        return $entries;
    }

    /**
     * @param  callable(array<string, mixed>): mixed  $listPage
     * @return Generator<string, ListedObject>
     */
    private function listing(callable $listPage, string $bucket, string $root, ?string $after, int $limit, bool $singlePage): Generator
    {
        $root = trim($root, '/');
        $prefix = $root === '' ? '' : $root.'/';
        $args = ['Bucket' => $bucket, 'Prefix' => $prefix, 'MaxKeys' => $limit];
        $previous = $after === null ? null : $prefix.$after;
        if ($previous !== null) {
            $args['StartAfter'] = $previous;
        }

        $previousToken = null;

        do {
            try {
                $page = $listPage($args);
            } catch (Throwable $failure) {
                throw new ReadFailure(self::FAILURE, $failure);
            }

            if (! is_array($page) || ! is_bool($page['IsTruncated'] ?? null)) {
                throw new RuntimeException(self::FAILURE);
            }

            // S3 can omit Contents when the prefix has no objects.
            $contents = array_key_exists('Contents', $page) ? $page['Contents'] : [];
            if (! is_array($contents) || ! array_is_list($contents) || count($contents) > $limit
                || (array_key_exists('KeyCount', $page) && $page['KeyCount'] !== count($contents))
                || (array_key_exists('Prefix', $page) && $page['Prefix'] !== $prefix)
                || ($page['CommonPrefixes'] ?? []) !== []) {
                throw new RuntimeException(self::FAILURE);
            }

            if ($page['IsTruncated']) {
                $token = $page['NextContinuationToken'] ?? null;
                // Check short token loops without retaining every page token. Strict
                // cross-page key ordering also rejects any replayed inventory.
                $currentToken = $args['ContinuationToken'] ?? null;
                if ($contents === [] || ! is_string($token) || trim($token) === ''
                    || $token === $currentToken || $token === $previousToken) {
                    throw new RuntimeException(self::FAILURE);
                }

                $previousToken = $currentToken;
                $args['ContinuationToken'] = $token;
            } elseif (array_key_exists('NextContinuationToken', $page)) {
                throw new RuntimeException(self::FAILURE);
            }

            foreach ($contents as $object) {
                if (! is_array($object)) {
                    throw new RuntimeException(self::FAILURE);
                }

                $key = $object['Key'] ?? null;
                $size = $object['Size'] ?? null;
                // The AWS SDK can return S3's 64-bit Size as a decimal string.
                // Reject overflow rather than silently saturating the byte count.
                if (is_string($size) && (string) (int) $size === $size) {
                    $size = (int) $size;
                }
                if (! is_string($key) || $key === '' || ! str_starts_with($key, $prefix)
                    || ! is_int($size) || $size < 0
                    || ($previous !== null && strcmp($previous, $key) >= 0)) {
                    throw new RuntimeException(self::FAILURE);
                }

                $previous = $key;
                $etag = $object['ETag'] ?? null;
                yield substr($key, strlen($prefix)) => new ListedObject($size, is_string($etag) ? $etag : null);
            }
        } while (! $singlePage && $page['IsTruncated']);
    }
}
