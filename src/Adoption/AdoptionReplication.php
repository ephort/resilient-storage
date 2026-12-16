<?php

namespace Ephort\ResilientStorage\Adoption;

use Closure;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Exceptions\OperationLeaseLostException;
use Ephort\ResilientStorage\Exceptions\ReplicationExecutionException;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Throwable;

/** The initial copy alone is create-only. Subsequent generations use ordinary replication. */
final readonly class AdoptionReplication
{
    public function __construct(private CreateOnlyReplica $transport, private RcloneConfigurationFactory $remotes) {}

    public static function allowed(FailoverState $state, ReplicationOperation $operation): bool
    {
        if (! isset($operation->adoption_uuid) || $state->adoption_uuid !== $operation->adoption_uuid
            || $state->epoch !== $operation->state_epoch || $state->fallback_ready
            || $state->active_backend !== $operation->source_backend || $state->preferred_backend !== $operation->source_backend
            || $state->fallback_backend !== $operation->target_backend || $state->recovery_phase !== RecoveryPhase::Idle
            || $operation->operation_type !== ReplicationOperationType::Copy || $operation->generation !== 1) {
            return false;
        }

        return Adoption::query()->useWritePdo()->whereKey($operation->adoption_uuid)
            ->where('logical_disk', $operation->logical_disk)->where('epoch', $state->epoch)->where('status', 'running')->exists();
    }

    public static function linked(AdoptionItem $item, ReplicationOperation $operation, Adoption $run): bool
    {
        return $operation->adoption_uuid === $run->uuid && $item->adoption_uuid === $run->uuid
            && $operation->state_epoch === $run->epoch && $operation->logical_disk === $run->logical_disk
            && $item->operation_uuid === $operation->uuid && $item->status === 'replicating'
            && $item->path === $operation->path && $item->path_hash === hash('sha256', $operation->path)
            && $item->path_hash === $operation->path_hash && $operation->checksum === $item->checksum
            && $operation->generation === 1 && $operation->operation_type === ReplicationOperationType::Copy
            && ObjectState::query()->useWritePdo()->whereKey($operation->storage_object_state_id)
                ->where('logical_disk', $run->logical_disk)->where('path_hash', $item->path_hash)
                ->where('generation', 1)->where('desired_state', DesiredObjectState::Present)
                ->where('checksum', $item->checksum)->where('latest_operation_uuid', $operation->uuid)->exists();
    }

    public function copy(ReplicationOperation $operation, Closure $guard): void
    {
        $layout = new AdoptionLayout($operation->logical_disk, $this->remotes);
        $layout->assertExclusive();
        $run = Adoption::query()->useWritePdo()->findOrFail($operation->adoption_uuid);
        $item = AdoptionItem::query()->useWritePdo()->where('operation_uuid', $operation->uuid)->firstOrFail();
        if (! $layout->writesEnabled || $layout->fingerprint !== $run->fingerprint
            || $layout->source->disk !== $operation->source_backend || $layout->target->disk !== $operation->target_backend
            || ! self::linked($item, $operation, $run)) {
            throw new ReplicationExecutionException('Adoption mapping or intent changed.', false);
        }
        try {
            $this->transport->copy($layout, $item, function () use ($guard, $operation, $layout, $run, $item): void {
                $guard();
                $current = AdoptionItem::query()->useWritePdo()->find($item->id);
                if ($current === null || ! self::linked($current, $operation, $run)
                    || $current->attributes_hash !== $item->attributes_hash || $current->size !== $item->size
                    || (new AdoptionLayout($operation->logical_disk, $this->remotes))->fingerprint !== $layout->fingerprint) {
                    throw new OperationLeaseLostException('Adoption replication intent changed.');
                }
            });
        } catch (OperationLeaseLostException $lost) {
            throw $lost;
        } catch (Throwable $failure) {
            $cause = $failure instanceof ReadFailure ? $failure->cause : ProviderFailureClassifier::exception($failure);
            throw new ReplicationExecutionException('Create-only replication failed.', $cause !== ProviderFailure::Permanent, cause: $cause);
        }
    }
}
