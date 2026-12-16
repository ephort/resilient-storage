<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Support\ReservedStoragePath;
use RuntimeException;

final readonly class VerificationPage
{
    /** @param  list<array{path: string, source: ListedObject, target: ListedObject}>  $pairs */
    private function __construct(
        public ?string $sourceCursor,
        public ?string $targetCursor,
        public bool $complete,
        public array $pairs,
    ) {}

    public static function next(
        S3BucketReader $source,
        S3BucketReader $target,
        ?string $sourceCursor,
        ?string $targetCursor,
        int $limit,
    ): self {
        $sources = $source->page($sourceCursor, $limit);
        $targets = $target->page($targetCursor, $limit);
        $pairs = [];
        $i = $j = 0;

        while (true) {
            while (isset($sources[$i]) && ReservedStoragePath::contains($sources[$i]['path'])) {
                $sourceCursor = $sources[$i++]['path'];
            }
            while (isset($targets[$j]) && ReservedStoragePath::contains($targets[$j]['path'])) {
                $targetCursor = $targets[$j++]['path'];
            }

            // Only a raw empty page proves exhaustion. Re-read any unmatched tail.
            if (! isset($sources[$i], $targets[$j])) {
                if (($sources === [] && isset($targets[$j])) || ($targets === [] && isset($sources[$i]))) {
                    throw new RuntimeException('Unexpected object in verification inventory.');
                }

                return new self($sourceCursor, $targetCursor, $sources === [] && $targets === [], $pairs);
            }

            ['path' => $path, 'object' => $left] = $sources[$i++];
            ['path' => $other, 'object' => $right] = $targets[$j++];
            if ($path !== $other || $left->size !== $right->size || ! S3BucketReader::validPath($path)
                || ! $source->fits($path) || ! $target->fits($path)
                || ! $left->hasCondition() || ! $right->hasCondition()) {
                throw new RuntimeException('Object inventories could not be verified.');
            }

            $pairs[] = ['path' => $path, 'source' => $left, 'target' => $right];
            $sourceCursor = $targetCursor = $path;
        }
    }
}
