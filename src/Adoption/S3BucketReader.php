<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Replication\RcloneRemoteConfiguration;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Generator;
use Illuminate\Filesystem\AwsS3V3Adapter;
use League\Flysystem\WhitespacePathNormalizer;
use Psr\Http\Message\StreamInterface;
use RuntimeException;

/** Read-only S3 operations. The SDK is supplied by the application's optional S3 adapter. */
final readonly class S3BucketReader
{
    public function __construct(
        private object $client,
        private string $bucket,
        private string $root,
    ) {}

    public static function forRemote(RcloneRemoteConfiguration $remote, PhysicalDiskFactory $disks): self
    {
        $adapter = $disks->disk($remote->disk);
        if (! $adapter instanceof AwsS3V3Adapter) {
            throw new RuntimeException('S3 adapter required.');
        }

        return new self($adapter->getClient(), $remote->bucket, $remote->root);
    }

    /** The exact key sorts before every longer key with the same prefix. */
    public function find(string $path): ?ListedObject
    {
        $key = $this->key($path);
        // Directory buckets do not guarantee lexicographic order.
        if ($key === '' || strlen($key) > 1024 || str_ends_with($this->bucket, '--x-s3')) {
            throw new RuntimeException('Cannot reliably look up S3 key.');
        }

        $entries = (new S3Inventory)->page(function (array $args) use ($key): array {
            $args['Prefix'] = $key;
            $page = $this->read('listObjectsV2', $args);
            if (($page['Prefix'] ?? null) !== $key || ! isset($page['KeyCount'])
                || ($page['MaxKeys'] ?? 1) !== 1 || ($page['Name'] ?? $this->bucket) !== $this->bucket
                || ($page['@metadata']['statusCode'] ?? 200) !== 200
                || isset($page['Delimiter']) || isset($page['StartAfter']) || isset($page['ContinuationToken'])) {
                throw new RuntimeException('Invalid S3 lookup response.');
            }

            // Inventory interprets its prefix as a directory. Validate raw keys instead.
            unset($page['Prefix']);

            return $page;
        }, $this->bucket, '', null, 1);

        if ($entries === []) {
            return null;
        }

        ['path' => $first, 'object' => $object] = $entries[0];
        if (! str_starts_with($first, $key) || ! $object->hasCondition()) {
            throw new RuntimeException('Invalid S3 lookup result.');
        }

        return $first === $key ? $object : null;
    }

    /** @return list<array{path: string, object: ListedObject}> */
    public function page(?string $after, int $limit): array
    {
        return (new S3Inventory)->page(fn (array $args): array => $this->read('listObjectsV2', $args),
            $this->bucket, $this->root, $after, $limit);
    }

    /** @return Generator<string, ListedObject> */
    public function objects(): Generator
    {
        return (new S3Inventory)->objects(
            fn (array $args): array => $this->read('listObjectsV2', $args),
            $this->bucket,
            $this->root,
        );
    }

    public static function validPath(string $path): bool
    {
        return $path !== '' && preg_match('/\p{C}/u', $path) === 0
            && ! str_contains($path, '\\') && ! in_array('..', explode('/', $path), true)
            && (new WhitespacePathNormalizer)->normalizePath($path) === $path;
    }

    public function fits(string $path): bool
    {
        return strlen($this->key($path)) <= 1024;
    }

    public function unversioned(): bool
    {
        $result = $this->read('getBucketVersioning', ['Bucket' => $this->bucket]);

        return ($result['@metadata']['statusCode'] ?? null) === 200
            && ! isset($result['Status']) && ! isset($result['MFADelete']);
    }

    /** Null denotes an unsupported object. Unreliable reads invalidate the scan. */
    public function inspect(string $path, ListedObject $listed, bool $verifyContent, int $maxSize): ?ObjectEvidence
    {
        if (! $listed->hasCondition()) {
            return null;
        }
        $object = ['Bucket' => $this->bucket, 'Key' => $this->key($path)];
        $conditional = $object + ['IfMatch' => $listed->etag];
        $head = $this->read('headObject', $conditional + ['@http' => ['decode_content' => false]]);
        $this->assertUnchanged($head, $listed);
        $headers = $this->headers($head);
        $metadata = $this->metadata($head);
        if ($headers === null || $metadata === null) {
            return null;
        }
        // HEAD does not reliably report tag counts on S3-compatible services.
        $tags = $this->read('getObjectTagging', $object);
        if (($tags['TagSet'] ?? null) !== []) {
            return null;
        }

        $checksum = null;
        if ($verifyContent) {
            $result = $this->read('getObject', $conditional + ['@http' => ['stream' => true, 'decode_content' => false]]);
            $body = $result['Body'] ?? null;
            if (! $body instanceof StreamInterface) {
                throw new RuntimeException('Object body unavailable.');
            }
            $checksum = (new StreamChecksum)->sha256($body, $listed->size, $maxSize);
            $this->assertUnchanged($result, $listed);
            // Metadata-only replacements can retain an ETag.
            if ($headers !== $this->headers($result) || $metadata !== $this->metadata($result)) {
                throw new RuntimeException('Object attributes changed during assessment.');
            }
        }

        return new ObjectEvidence($headers, $metadata, $checksum);
    }

    private function key(string $path): string
    {
        return $this->root === '' ? $path : $this->root.'/'.$path;
    }

    /** @param array<string, mixed> $result */
    private function assertUnchanged(array $result, ListedObject $listed): void
    {
        $size = $result['ContentLength'] ?? null;
        if (($result['ETag'] ?? null) !== $listed->etag || ($size !== $listed->size && $size !== (string) $listed->size)) {
            throw new RuntimeException('Object changed during assessment.');
        }
    }

    /**
     * @param  array<string, mixed>  $result
     * @return array<string, string>|null
     */
    private function headers(array $result): ?array
    {
        foreach (['VersionId', 'ServerSideEncryption', 'SSECustomerAlgorithm', 'ObjectLockMode',
            'ObjectLockRetainUntilDate', 'ObjectLockLegalHoldStatus', 'WebsiteRedirectLocation',
            'Expiration', 'Expires', 'ExpiresString', 'Restore', 'ReplicationStatus'] as $name) {
            if (isset($result[$name])) {
                return null;
            }
        }
        if (($result['StorageClass'] ?? 'STANDARD') !== 'STANDARD'
            || ! in_array($result['MissingMeta'] ?? 0, [0, '0'], true)
            || ! in_array($result['TagCount'] ?? 0, [0, '0'], true)) {
            return null;
        }

        $headers = [];
        foreach (['ContentType', 'CacheControl', 'ContentDisposition', 'ContentLanguage', 'ContentEncoding'] as $name) {
            if (isset($result[$name])) {
                $value = $result[$name];
                if (! is_string($value) || trim($value) === '' || preg_match('/[\x00-\x1f\x7f]/', $value)) {
                    return null;
                }
                $headers[$name] = $value;
            }
        }

        return isset($headers['ContentType']) ? $headers : null;
    }

    /**
     * @param  array<string, mixed>  $result
     * @return array<string, string>|null
     */
    private function metadata(array $result): ?array
    {
        $values = $result['Metadata'] ?? [];
        if (! is_array($values)) {
            return null;
        }
        $metadata = [];
        foreach ($values as $key => $value) {
            if (! is_string($key) || ! is_string($value) || ! preg_match('/^[a-zA-Z0-9._-]+$/D', $key)
                || trim($value) !== $value || preg_match('/[^\x20-\x7e]/', $value)) {
                return null;
            }
            $key = strtolower($key);
            // These names are reserved or normalized away by rclone.
            if (isset($metadata[$key]) || in_array($key, ['atime', 'utime', 'md5chksum',
                'content-type', 'cache-control', 'content-disposition', 'content-encoding', 'content-language'], true)) {
                return null;
            }
            $metadata[$key] = $value;
        }
        ksort($metadata);

        return $metadata;
    }

    /**
     * @param  array<string, mixed>  $args
     * @return array<string, mixed>
     */
    private function read(string $method, array $args): array
    {
        $call = [$this->client, $method];
        if (! is_callable($call)) {
            throw new RuntimeException('Required S3 read operation unavailable.');
        }

        return $call($args)->toArray();
    }
}
