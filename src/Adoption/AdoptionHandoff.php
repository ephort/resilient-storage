<?php

namespace Ephort\ResilientStorage\Adoption;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Illuminate\Cache\Lock;
use Illuminate\Contracts\Cache\LockTimeoutException;
use RuntimeException;
use Throwable;

/** No ordinary outbox operation exists until the primary's reserved identity is proven. */
final readonly class AdoptionHandoff
{
    public function __construct(
        private AdoptionCoordinator $coordinator,
        private ReplicationOutbox $outbox,
        private SourcePreparation $source,
        private CreateOnlyReplica $target,
    ) {}

    public function prepare(AdoptionLayout $layout, AdoptionItem $lease): void
    {
        try {
            $this->outbox->withAdoptionLock($layout->mapping->logicalDisk, $lease->path, function (Lock $lock) use ($layout, $lease): void {
                $guard = function () use ($layout, $lease, $lock): void {
                    $owned = $this->coordinator->withInspection($layout, $lease, function (AdoptionItem $item, Adoption $run) use ($lock): bool {
                        $this->assertUntracked($item, $run);

                        return $lock->isOwnedByCurrentProcess();
                    });
                    if (! $owned) {
                        throw new OperationLeaseLostException('Adoption reservation expired.');
                    }
                };
                $started = CarbonImmutable::now();
                try {
                    $guard();
                    $this->target->conditionalPut($layout);
                    $evidence = $this->source->prepare($layout, $lease, $guard);
                } catch (OperationLeaseLostException) {
                    return;
                } catch (Throwable $failure) {
                    $cause = $failure instanceof ReadFailure ? $failure->cause : ProviderFailureClassifier::exception($failure);
                    $this->deferOrBlock($layout, $lease, $started, $cause);

                    return;
                }

                $this->coordinator->withInspection($layout, $lease, function (AdoptionItem $item, Adoption $run) use ($layout, $evidence, $lock): void {
                    if (! $lock->isOwnedByCurrentProcess()) {
                        return;
                    }
                    $this->assertUntracked($item, $run);
                    $metadata = array_diff_key($evidence->metadata, AdoptionIntent::fromItem($item)->identity());
                    $path = ['logical_disk' => $run->logical_disk, 'path' => $item->path, 'path_hash' => $item->path_hash,
                        'generation' => 1, 'checksum' => $item->checksum];
                    $object = ObjectState::create($path + [
                        'desired_state' => DesiredObjectState::Present, 'latest_operation_uuid' => $item->operation_uuid,
                    ]);
                    ReplicationOperation::create($path + [
                        'uuid' => $item->operation_uuid, 'storage_object_state_id' => $object->id,
                        'adoption_uuid' => $run->uuid, 'state_epoch' => $run->epoch,
                        'operation_type' => ReplicationOperationType::Copy, 'status' => ReplicationStatus::Pending,
                        'authoritative_backend' => $layout->source->disk, 'source_backend' => $layout->source->disk,
                        'target_backend' => $layout->target->disk, 'source_applied_at' => now(), 'available_at' => now(),
                        'object_metadata' => [
                            'visibility' => 'private', 'content_type' => $evidence->headers['ContentType'],
                            'metadata' => $metadata, 'headers' => $evidence->headers,
                            'adopted_attributes_hash' => $item->attributes_hash,
                        ],
                    ]);
                    $item->update(['status' => 'replicating', 'lease_token' => null, 'lease_expires_at' => null]);
                });
            });
        } catch (LockTimeoutException) {
            // The sweep retries the same intent after the reservation expires.
        }
    }

    private function assertUntracked(AdoptionItem $item, Adoption $run): void
    {
        if (ObjectState::query()->where('logical_disk', $run->logical_disk)->where('path_hash', $item->path_hash)->exists()
            || ReplicationOperation::query()->whereKey($item->operation_uuid)->exists()) {
            throw new RuntimeException('Unexpected object history during adoption.');
        }
    }

    private function deferOrBlock(AdoptionLayout $layout, AdoptionItem $lease, CarbonImmutable $started, ProviderFailure $cause): void
    {
        $this->coordinator->withInspection($layout, $lease, function (AdoptionItem $item, Adoption $run) use ($layout, $started, $cause): void {
            $dependencies = [$layout->source->disk, $layout->target->disk];
            if ($cause === ProviderFailure::Unavailable) {
                foreach ($dependencies as $backend) {
                    ProviderRecovery::suspend($run->logical_disk, $backend, $started);
                }
            } elseif ($cause === ProviderFailure::Throttled) {
                ProviderRecovery::throttled($run->logical_disk, $dependencies, $started);
            } else {
                $run->status = 'blocked';
                $run->blocked_reason = 'preparation_failed';
                $run->revision++;
                $run->save();
            }
            $item->update(['status' => $run->status === 'blocked' ? 'failed' : 'inspected',
                'lease_token' => null, 'lease_expires_at' => null]);
        });
    }
}
