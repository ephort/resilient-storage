<?php

namespace Ephort\ResilientStorage\Adoption;

use Closure;
use Ephort\ResilientStorage\Filesystem\ReplayableContent;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Replication\RcloneRemoteConfiguration;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use GuzzleHttp\Psr7\StreamWrapper;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Psr\Http\Message\StreamInterface;
use RuntimeException;
use Throwable;

/** @internal */
final readonly class CreateOnlyReplica
{
    public function __construct(
        private PhysicalDiskFactory $disks,
        private TemporaryStreamSpool $spool,
    ) {}

    public function copy(AdoptionLayout $layout, AdoptionItem $item, Closure $guard): void
    {
        if ($layout->writesEnabled !== true || ! $layout->accepts($item->path, new ListedObject($item->size, $item->etag))) {
            throw new RuntimeException('Replica creation is not supported.');
        }
        $intent = AdoptionIntent::fromItem($item);
        $source = S3BucketReader::forRemote($layout->source, $this->disks);
        $target = S3BucketReader::forRemote($layout->target, $this->disks);
        if (! $source->unversioned() || ! $target->unversioned()) {
            throw new RuntimeException('Replica creation requires unversioned buckets.');
        }

        $listed = $source->find($item->path);
        if ($listed === null) {
            throw new RuntimeException('Adoption source missing.');
        }
        $evidence = $this->verify($source, $item, $listed, $intent, $layout->maxSize);
        $existing = $target->find($item->path);
        if ($existing !== null) {
            $this->verify($target, $item, $existing, $intent, $layout->maxSize);

            return;
        }

        $put = $this->conditionalPut($layout);
        $content = $this->download($layout->source, $item->path, $listed);
        try {
            if ($content->size() !== $item->size || $content->checksum() !== $item->checksum) {
                throw new RuntimeException('Adoption source content changed.');
            }
            $stream = $content->openStream();
            $request = $this->object($layout->target, $item->path) + [
                'IfNoneMatch' => '*',
                'Body' => $stream,
                'ContentLength' => $content->size(),
                'Metadata' => $evidence->metadata,
            ] + $evidence->headers;
            $guard();
            try {
                $put($request);
            } catch (Throwable $error) {
                // A competing creator must pass the same fresh verification as our own PUT.
                if (! $this->conditionalConflict($error)) {
                    throw $error;
                }
            }
        } finally {
            if (isset($stream) && is_resource($stream)) {
                fclose($stream);
            }
            $content->cleanup();
        }

        $created = $target->find($item->path);
        if ($created === null) {
            throw new RuntimeException('Adoption replica missing after creation.');
        }
        $this->verify($target, $item, $created, $intent, $layout->maxSize);
    }

    /** Check the SDK before altering the source, not just before uploading. */
    public function conditionalPut(AdoptionLayout $layout): callable
    {
        $client = $this->client($layout->target);
        $put = [$client, 'putObject'];
        if (! is_callable($put) || $client->getApi()->getOperation('PutObject')->getInput()->hasMember('IfNoneMatch') !== true) {
            throw new RuntimeException('Conditional replica creation unavailable.');
        }

        return $put;
    }

    private function conditionalConflict(Throwable $error): bool
    {
        $status = method_exists($error, 'getStatusCode') ? $error->getStatusCode() : null;
        $code = method_exists($error, 'getAwsErrorCode') ? $error->getAwsErrorCode() : null;

        return match ($code) {
            'ConditionalRequestConflict' => $status === null || $status === 409,
            'PreconditionFailed' => $status === null || $status === 412,
            null, '' => $status === 409 || $status === 412,
            default => false,
        };
    }

    private function verify(S3BucketReader $reader, AdoptionItem $item, ListedObject $listed, AdoptionIntent $intent, int $maxSize): ObjectEvidence
    {
        $evidence = $reader->inspect($item->path, $listed, true, $maxSize);
        if ($evidence === null || ! $intent->matchesApplied($listed, $evidence)) {
            throw new RuntimeException('Object conflicts with adoption intent.');
        }

        return $evidence;
    }

    private function download(RcloneRemoteConfiguration $remote, string $path, ListedObject $listed): ReplayableContent
    {
        $result = $this->client($remote)->getObject($this->object($remote, $path) + [
            'IfMatch' => $listed->etag,
            '@http' => ['stream' => true, 'decode_content' => false],
        ]);
        $body = $result['Body'] ?? null;
        if (! $body instanceof StreamInterface) {
            throw new RuntimeException('Adoption source body unavailable.');
        }
        try {
            if (($result['ETag'] ?? null) !== $listed->etag
                || ! in_array($result['ContentLength'] ?? null, [$listed->size, (string) $listed->size], true)) {
                throw new RuntimeException('Adoption source changed.');
            }
            $stream = StreamWrapper::getResource($body);
            try {
                return $this->spool->spool($stream);
            } finally {
                fclose($stream);
            }
        } finally {
            $body->close();
        }
    }

    /** @return array{Bucket: string, Key: string} */
    private function object(RcloneRemoteConfiguration $remote, string $path): array
    {
        return ['Bucket' => $remote->bucket, 'Key' => $remote->root === '' ? $path : $remote->root.'/'.$path];
    }

    /** The S3 SDK is optional. */
    private function client(RcloneRemoteConfiguration $remote): mixed
    {
        $adapter = $this->disks->disk($remote->disk);
        if (! $adapter instanceof AwsS3V3Adapter) {
            throw new RuntimeException('S3 adapter required.');
        }

        return $adapter->getClient();
    }
}
