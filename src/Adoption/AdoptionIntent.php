<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Models\AdoptionItem;
use Illuminate\Support\Str;
use RuntimeException;

/** Recovery evidence for a previously untracked key. A tombstone is never a first generation. */
final readonly class AdoptionIntent
{
    private function __construct(
        private int $size,
        private string $etag,
        private string $attributesHash,
        private string $checksum,
        private string $uuid,
    ) {}

    public static function fromItem(AdoptionItem $item): self
    {
        if ($item->operation_uuid === null || ! Str::isUuid($item->operation_uuid)
            || $item->checksum === null || ! preg_match('/^[a-f0-9]{64}$/D', $item->checksum)
            || $item->attributes_hash === null || ! preg_match('/^[a-f0-9]{64}$/D', $item->attributes_hash)
            || $item->size < 0 || ! (new ListedObject($item->size, $item->etag))->hasCondition()) {
            throw new RuntimeException('Incomplete adoption intent.');
        }

        return new self($item->size, $item->etag, $item->attributes_hash, $item->checksum, $item->operation_uuid);
    }

    /** @return array<string, string> */
    public function identity(): array
    {
        return self::fields($this->uuid, $this->checksum);
    }

    /** @return array<string, string> */
    private static function fields(string $uuid, string $checksum): array
    {
        return [
            'resilient-operation-uuid' => $uuid,
            'resilient-generation' => '1',
            'resilient-checksum' => $checksum,
            'resilient-visibility' => 'private',
        ];
    }

    public function matchesOriginal(ListedObject $listed, ObjectEvidence $source): bool
    {
        return $listed->size === $this->size && $listed->etag === $this->etag
            && $source->checksum === $this->checksum && $source->attributesHash() === $this->attributesHash
            && ! $source->hasManagedMetadata() && ! $source->hasTransferTimestamps()
            && self::hasMetadataCapacity($source->metadata);
    }

    /** A successful rewrite or create can change the ETag. Require all other evidence. */
    public function matchesApplied(ListedObject $listed, ObjectEvidence $observed): bool
    {
        if (! $listed->hasCondition() || $listed->size !== $this->size || $observed->checksum !== $this->checksum) {
            return false;
        }
        $metadata = $observed->metadata;
        foreach ($this->identity() as $key => $value) {
            if (($metadata[$key] ?? null) !== $value) {
                return false;
            }
            unset($metadata[$key]);
        }
        $original = new ObjectEvidence($observed->headers, $metadata, $observed->checksum);

        return $original->attributesHash() === $this->attributesHash;
    }

    /** @param array<string, string> $metadata */
    public static function hasMetadataCapacity(array $metadata): bool
    {
        $bytes = 0;
        // Include the additional headers even during a dry run without a checksum.
        foreach ($metadata + self::fields(str_repeat('0', 36), str_repeat('0', 64)) as $key => $value) {
            $bytes += strlen('x-amz-meta-'.$key) + strlen($value);
        }

        return $bytes <= 2048;
    }
}
