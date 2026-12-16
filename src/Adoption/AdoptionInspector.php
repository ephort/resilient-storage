<?php

namespace Ephort\ResilientStorage\Adoption;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Support\Str;
use RuntimeException;
use Throwable;

/** Recheck a discovered key on both providers. Inspection never establishes a new generation. */
final readonly class AdoptionInspector
{
    public function __construct(private AdoptionCoordinator $coordinator, private PhysicalDiskFactory $disks) {}

    /** @return array{AdoptionLayout, AdoptionItem}|null Consumed reservation for queue refill. */
    public function inspect(int $id, string $token): ?array
    {
        $work = $this->coordinator->beginInspection($id, $token);
        if ($work === null) {
            return null;
        }
        [$layout, $lease] = $work;
        if ($lease->operation_uuid !== null) {
            app(AdoptionHandoff::class)->prepare($layout, $lease);

            return $work;
        }
        $backend = $layout->target->disk;
        $started = CarbonImmutable::now();
        try {
            $target = S3BucketReader::forRemote($layout->target, $this->disks);
            if (! $target->unversioned()) {
                throw new RuntimeException('Unsupported destination.');
            }
            $other = $target->find($lease->path);
            if (($other !== null && $other->size !== $lease->size)
                || ($lease->target_etag !== null && $other?->etag !== $lease->target_etag)) {
                throw new RuntimeException('Conflicting destination.');
            }
            $second = $other === null ? null : $target->inspect($lease->path, $other, true, $layout->maxSize);
            if ($other !== null && $second === null) {
                throw new RuntimeException('Unsupported destination.');
            }
            $backend = $layout->source->disk;
            $started = CarbonImmutable::now();
            $source = S3BucketReader::forRemote($layout->source, $this->disks);
            if (! $source->unversioned()) {
                throw new RuntimeException('Unsupported source.');
            }
            $first = $source->inspect($lease->path, new ListedObject($lease->size, $lease->etag), true, $layout->maxSize);
            if ($first === null || $first->checksum === null) {
                throw new RuntimeException('Unsupported source.');
            }
        } catch (Throwable $failure) {
            $cause = $failure instanceof ReadFailure ? $failure->cause : ProviderFailureClassifier::exception($failure);
            $this->failed($layout, $lease, $backend, $started, $cause);

            return null;
        }

        $this->coordinator->withInspection($layout, $lease, function (AdoptionItem $item, Adoption $run, FailoverState $state) use ($first, $second): void {
            $object = ObjectState::query()->where('logical_disk', $run->logical_disk)
                ->where('path_hash', $item->path_hash)->lockForUpdate()->first();
            if ($item->target_etag === null && $object === null && $second === null && ! $first->hasManagedMetadata() && ! $first->hasTransferTimestamps()) {
                if (! AdoptionIntent::hasMetadataCapacity($first->metadata)) {
                    $this->block($item, $run, 'unsupported_metadata');

                    return;
                }
                // Reserve the identity without exposing an ordinary Preparing
                // operation to abandoned-mutation recovery.
                $item->operation_uuid = Str::uuid()->toString();
                $item->checksum = $first->checksum;
                $item->attributes_hash = $first->attributesHash();
                $this->release($item, 'inspected');
            } elseif ($object !== null && $second !== null && $first->matchesHistory($item->path, $object, $second)) {
                if ($item->target_etag === null) {
                    $run->completed_count++;
                    $run->completed_bytes += $item->size;
                } else {
                    $run->verified_count++;
                    $run->verified_bytes += $item->size;
                }
                $run->save();
                $item->delete();
            } else {
                $this->block($item, $run, 'conflicting_object');

                return;
            }
            ProviderRecovery::completed($state, $state->preferred_backend);
            if ($state->fallback_backend !== null) {
                ProviderRecovery::completed($state, $state->fallback_backend);
            }
        });

        return $work;
    }

    private function failed(AdoptionLayout $layout, AdoptionItem $lease, string $backend, CarbonImmutable $started, ProviderFailure $cause): void
    {
        $this->coordinator->withInspection($layout, $lease, function (AdoptionItem $item, Adoption $run) use ($backend, $started, $cause): void {
            if ($cause === ProviderFailure::Unavailable) {
                ProviderRecovery::suspend($run->logical_disk, $backend, $started);
            } elseif ($cause === ProviderFailure::Throttled) {
                ProviderRecovery::throttled($run->logical_disk, [$backend], $started);
            } else {
                $this->block($item, $run, 'inspection_failed');

                return;
            }
            $this->release($item, 'pending');
        });
    }

    private function block(AdoptionItem $item, Adoption $run, string $reason): void
    {
        $this->release($item, 'failed');
        $run->status = 'blocked';
        $run->blocked_reason = $reason;
        $run->revision++;
        $run->save();
    }

    private function release(AdoptionItem $item, string $status): void
    {
        $item->status = $status;
        $item->lease_token = $item->lease_expires_at = null;
        $item->save();
    }
}
