<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Cache\Lock;
use Illuminate\Database\QueryException;
use Throwable;

/** One bounded portion of the full disk check. Mutations invalidate the verifying epoch. */
final readonly class AdoptedFailback
{
    public function __construct(
        private RcloneConfigurationFactory $remotes,
        private PhysicalDiskFactory $disks,
        private ReplicationOutbox $outbox,
        private StorageStateManager $states,
    ) {}

    /** True requests another page; null means that this delivery lost its fence. */
    public function advance(string $disk, int $epoch, Lock $lock): ReplicationResult|true|null
    {
        $snapshot = FailoverState::query()->useWritePdo()->where('logical_disk', $disk)->firstOrFail();
        if ($snapshot->epoch !== $epoch || $snapshot->recovery_phase !== RecoveryPhase::Verifying) {
            return null;
        }
        $previous = $snapshot->recovery_checkpoint;
        $count = $previous['count'] ?? 0;
        $budget = min(60, max(1, (int) config('resilient-storage.timeouts.process', 300) / 2));
        $deadline = hrtime(true) + $budget * 1_000_000_000;
        try {
            $layout = new AdoptionLayout($disk, $this->remotes);
            $layout->assertExclusive();
            if ($layout->namespaceFingerprint !== $snapshot->adopted_namespace
                || $snapshot->active_backend !== $layout->target->disk
                || ($previous !== null && $previous['epoch'] !== $epoch)) {
                return ReplicationResult::failure('Recovery namespace changed.', false);
            }
            $primary = S3BucketReader::forRemote($layout->source, $this->disks);
            $fallback = S3BucketReader::forRemote($layout->target, $this->disks);
            if (! $primary->unversioned() || ! $fallback->unversioned()) {
                return ReplicationResult::failure('Recovery requires unversioned buckets.', false);
            }
            $page = VerificationPage::next($primary, $fallback, $previous['primary'] ?? null, $previous['fallback'] ?? null, 32);
            $left = $page->sourceCursor;
            $right = $page->targetCursor;
            $bytes = 0;
            $last = null;
            foreach ($page->pairs as ['path' => $path, 'source' => $source, 'target' => $target]) {
                if ($last !== null && (hrtime(true) >= $deadline || $bytes + $source->size > 64 * 1024 * 1024)) {
                    $left = $right = $last;
                    break;
                }
                $object = ObjectState::query()->useWritePdo()->where('logical_disk', $disk)
                    ->where('path_hash', hash('sha256', $path))->first();
                if ($object === null || $object->desired_state !== DesiredObjectState::Present || $object->path !== $path) {
                    return ReplicationResult::failure('Unexpected object during recovery.', false);
                }
                $first = $primary->inspect($path, $source, true, $layout->maxSize);
                $second = $fallback->inspect($path, $target, true, $layout->maxSize);
                if ($first === null || $second === null || ! $first->matchesHistory($path, $object, $second)) {
                    return ReplicationResult::failure('Recovery content or metadata mismatch.', false);
                }
                $bytes += $source->size;
                $last = $path;
                $count++;
            }
        } catch (QueryException $failure) {
            throw $failure;
        } catch (Throwable $failure) {
            $cause = $failure instanceof ReadFailure ? $failure->cause : ProviderFailureClassifier::exception($failure);

            return ReplicationResult::failure('Recovery inventory check failed.',
                in_array($cause, [ProviderFailure::Unavailable, ProviderFailure::Throttled, ProviderFailure::LocalTimeout], true)
                    || ($failure instanceof ReadFailure && $failure->incomplete && $cause === ProviderFailure::Unknown),
                cause: $cause);
        }

        if ($page->complete && $count !== ObjectState::query()->useWritePdo()->where('logical_disk', $disk)
            ->where('desired_state', DesiredObjectState::Present)->count()) {
            return ReplicationResult::failure('Recovery inventory is incomplete.', false);
        }

        return $snapshot->getConnection()->transaction(function () use ($snapshot, $disk, $epoch, $lock, $left, $right, $count, $page): ReplicationResult|true|null {
            $state = FailoverState::query()->lockForUpdate()->findOrFail($snapshot->id);
            if ($state->epoch !== $epoch || $state->recovery_phase !== RecoveryPhase::Verifying
                || $state->recovery_checkpoint !== $snapshot->recovery_checkpoint || $state->isAdopting()
                || $state->adopted_namespace !== $snapshot->adopted_namespace
                || ! $this->states->readyForVerification($disk, $epoch) || $this->outbox->hasUnfinishedWork($disk)
                || ! $lock->isOwnedByCurrentProcess()) {
                return null;
            }
            if ((new AdoptionLayout($disk, $this->remotes))->namespaceFingerprint !== $state->adopted_namespace) {
                return ReplicationResult::failure('Recovery namespace changed.', false);
            }
            $state->recovery_checkpoint = ['epoch' => $epoch, 'primary' => $left, 'fallback' => $right,
                'count' => $count, 'complete' => $page->complete];
            $state->save();

            return $page->complete ? ReplicationResult::success('Recovery inventory verified.') : true;
        }, 3);
    }
}
