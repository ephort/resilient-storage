<?php

namespace Ephort\ResilientStorage\Adoption;

use Closure;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Filesystem\AwsS3V3Adapter;
use RuntimeException;

/** @internal */
final readonly class SourcePreparation
{
    public function __construct(private PhysicalDiskFactory $disks) {}

    /** @param Closure(): void $guard */
    public function prepare(AdoptionLayout $layout, AdoptionItem $item, Closure $guard): ObjectEvidence
    {
        if ($layout->writesEnabled !== true) {
            throw new RuntimeException('Adoption writes are disabled.');
        }

        $intent = AdoptionIntent::fromItem($item);
        $path = $item->path;
        $source = S3BucketReader::forRemote($layout->source, $this->disks);
        $fallback = S3BucketReader::forRemote($layout->target, $this->disks);
        if (! $source->unversioned() || ! $fallback->unversioned() || $fallback->find($path) !== null) {
            throw new RuntimeException('Adoption prerequisites no longer hold.');
        }

        [$listed, $evidence] = $this->observe($source, $layout, $path);
        if (! $intent->matchesApplied($listed, $evidence)) {
            if (! $intent->matchesOriginal($listed, $evidence)) {
                throw new RuntimeException('Adoption source changed.');
            }

            $remote = $layout->source;
            $key = $remote->root === '' ? $path : $remote->root.'/'.$path;
            $copy = $this->conditionalCopy($remote->disk);
            $args = $evidence->headers + [
                'Bucket' => $remote->bucket,
                'Key' => $key,
                'CopySource' => str_replace('%2F', '/', rawurlencode($remote->bucket.'/'.$key)),
                'CopySourceIfMatch' => $listed->etag,
                'MetadataDirective' => 'REPLACE',
                'Metadata' => $evidence->metadata + $intent->identity(),
                'TaggingDirective' => 'COPY',
            ];
            $guard();
            $copy($args);

            [$listed, $evidence] = $this->observe($source, $layout, $path);
            if (! $intent->matchesApplied($listed, $evidence)) {
                throw new RuntimeException('Adoption source verification failed.');
            }
        }

        $guard();

        return $evidence;
    }

    /** @return array{ListedObject, ObjectEvidence} */
    private function observe(S3BucketReader $source, AdoptionLayout $layout, string $path): array
    {
        $listed = $source->find($path);
        if ($listed === null || ! $layout->accepts($path, $listed)
            || ($evidence = $source->inspect($path, $listed, true, $layout->maxSize)) === null) {
            throw new RuntimeException('Adoption source unavailable or unsupported.');
        }

        return [$listed, $evidence];
    }

    public function conditionalCopy(string $disk): callable
    {
        $adapter = $this->disks->disk($disk);
        if (! $adapter instanceof AwsS3V3Adapter) {
            throw new RuntimeException('S3 adapter required.');
        }

        // The optional SDK dispatches operations through __call; check its input model too.
        $client = $adapter->getClient();
        $copy = [$client, 'copyObject'];
        $api = [$client, 'getApi'];
        if (! is_callable($copy) || ! is_callable($api)
            || $api()->getOperation('CopyObject')->getInput()->hasMember('CopySourceIfMatch') !== true) {
            throw new RuntimeException('Conditional S3 copy unavailable.');
        }

        return $copy;
    }
}
