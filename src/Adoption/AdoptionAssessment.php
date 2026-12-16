<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Support\ReservedStoragePath;
use RuntimeException;

/** One read-only assessment. No readiness changes, even after a full content scan. */
final class AdoptionAssessment
{
    public int $primary = 0;

    public int $fallback = 0;

    public int $bytes = 0;

    public int $candidates = 0;

    public int $candidateBytes = 0;

    public int $tracked = 0;

    public int $fallbackOnly = 0;

    public int $conflicts = 0;

    public int $unsupported = 0;

    public int $reserved = 0;

    public int $unsupportedMetadata = 0;

    public int $matchingUntracked = 0;

    public int $missing = 0;

    private int $observedPresent = 0;

    public function __construct(
        private readonly S3BucketReader $source,
        private readonly S3BucketReader $target,
        private readonly int $maxSize,
        private readonly bool $verifyContent,
    ) {}

    /** Merge ordered listings, querying durable state once per bounded batch. */
    public function inspect(string $disk): void
    {
        $primary = $this->source->objects();
        $fallback = $this->target->objects();
        $batch = [];
        while ($primary->valid() || $fallback->valid()) {
            $source = $primary->valid() ? $primary->key() : null;
            $target = $fallback->valid() ? $fallback->key() : null;
            $path = $source === null || ($target !== null && strcmp($target, $source) < 0)
                ? $target : $source;
            if ($path === null) {
                throw new RuntimeException('Invalid inventory key.');
            }

            $listed = $source === $path ? $primary->current() : null;
            $other = $target === $path ? $fallback->current() : null;
            if ($listed !== null) {
                $primary->next();
            }
            if ($other !== null) {
                $fallback->next();
            }

            if (ReservedStoragePath::contains($path)) {
                $this->reserved++;

                continue;
            }
            $batch[hash('sha256', $path)] = [$path, $listed, $other];
            if (count($batch) === 500) {
                $this->classify($disk, $batch);
                $batch = [];
            }
        }
        if ($batch !== []) {
            $this->classify($disk, $batch);
        }
        $present = ObjectState::query()->useWritePdo()->where('logical_disk', $disk)
            ->where('desired_state', DesiredObjectState::Present)->count();
        $this->missing = $present - $this->observedPresent;
        if ($this->missing < 0) {
            throw new RuntimeException('Managed inventory changed during assessment.');
        }
    }

    /** @param array<string, array{string, ?ListedObject, ?ListedObject}> $batch */
    private function classify(string $disk, array $batch): void
    {
        $states = ObjectState::query()->useWritePdo()->where('logical_disk', $disk)
            ->whereIn('path_hash', array_keys($batch))->get()->keyBy('path_hash');
        $operations = ReplicationOperation::query()->useWritePdo()->where('logical_disk', $disk)
            ->whereIn('uuid', $states->pluck('latest_operation_uuid')->filter())
            ->where('operation_type', ReplicationOperationType::Copy)
            ->where('status', ReplicationStatus::Completed)
            ->get(['uuid', 'storage_object_state_id', 'generation', 'checksum', 'path', 'object_metadata', 'adoption_uuid'])->keyBy('uuid');

        foreach ($batch as $hash => [$path, $listed, $other]) {
            if ($other !== null) {
                $this->fallback++;
            }
            if ($listed === null) {
                $this->fallbackOnly++;

                continue;
            }
            $this->primary++;
            $this->bytes += $listed->size;
            $state = $states->get($hash);
            if ($state?->desired_state === DesiredObjectState::Present && $state->path === $path) {
                $this->observedPresent++;
            }
            if ($listed->size > $this->maxSize || ! $this->source->fits($path) || ! $this->target->fits($path)
                || ! S3BucketReader::validPath($path)) {
                $this->unsupported++;

                continue;
            }
            if ($other !== null && $other->size !== $listed->size) {
                $this->conflicts++;

                continue;
            }
            if ($state !== null) {
                $uuid = $state->latest_operation_uuid;
                $operation = $uuid === null ? null : $operations->get($uuid);
                if ($other === null || ! ObjectEvidence::ownsPath($state, $operation, $path)) {
                    $this->conflicts++;

                    continue;
                }
            }
            $first = $this->source->inspect($path, $listed, $this->verifyContent, $this->maxSize);
            $second = $other === null ? null : $this->target->inspect($path, $other, $this->verifyContent, $this->maxSize);
            if ($first === null || ($other !== null && $second === null)) {
                $this->unsupportedMetadata++;
            } elseif ($second !== null && $state !== null) {
                $declared = $operation->object_metadata['metadata'] ?? [];
                if (is_array($declared) && $first->matchesManagedCopy($second, $state, $declared)
                    && $first->preservesOriginal($operation)) {
                    $this->tracked++;
                } else {
                    $this->conflicts++;
                }
            } elseif ($first->hasTransferTimestamps() || $second?->hasTransferTimestamps()) {
                $this->unsupportedMetadata++;
            } elseif ($first->hasManagedMetadata() || ($second !== null && ! $first->matches($second))) {
                $this->conflicts++;
            } elseif ($second !== null) {
                // Even matching bytes cannot establish ownership of an existing target.
                $this->matchingUntracked++;
            } elseif (! AdoptionIntent::hasMetadataCapacity($first->metadata)) {
                $this->unsupportedMetadata++;
            } else {
                $this->candidates++;
                $this->candidateBytes += $listed->size;
            }
        }
    }
}
