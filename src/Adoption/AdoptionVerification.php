<?php

namespace Ephort\ResilientStorage\Adoption;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Health\ProviderFailureClassifier;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\State\ProviderRecovery;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\Support\LogicalDiskMutationLock;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Cache\Lock;
use RuntimeException;
use Throwable;

/** Reuse the inspection queue for one paired inventory page at a time. */
final readonly class AdoptionVerification
{
    public function __construct(
        private AdoptionCoordinator $coordinator,
        private RcloneConfigurationFactory $remotes,
        private PhysicalDiskFactory $disks,
        private ReplicationOutbox $outbox,
        private LogicalDiskMutationLock $locks,
    ) {}

    /** Returns true only when this sweep completed the run. */
    public function advance(string $disk, string $uuid): bool
    {
        $layout = new AdoptionLayout($disk, $this->remotes);
        if (! $layout->writesEnabled) {
            return false;
        }
        $snapshot = null;
        $this->coordinator->withRun($layout, $uuid, function (FailoverState $state, Adoption $run) use (&$snapshot): void {
            $snapshot = null;
            if (! in_array($run->status, ['running', 'verifying'], true) || ! $run->discovery_complete
                || $run->completed_count !== $run->discovered_count || $run->completed_bytes !== $run->discovered_bytes
                || AdoptionItem::query()->where('adoption_uuid', $run->uuid)->exists() || ! $this->healthy($state, $run)) {
                return;
            }
            if ($run->verification_started_at === null || ! $this->continuous($state, $run)) {
                self::reset($run);
                $run->verification_started_at = CarbonImmutable::now();
                $run->status = 'verifying';
                $run->revision++;
                $run->save();
            }
            $snapshot = $run;
        });
        if (! $snapshot instanceof Adoption) {
            return false;
        }

        $started = CarbonImmutable::now();
        try {
            $source = S3BucketReader::forRemote($layout->source, $this->disks);
            $target = S3BucketReader::forRemote($layout->target, $this->disks);
            if (! $source->unversioned() || ! $target->unversioned()) {
                throw new RuntimeException('Bucket eligibility changed.');
            }
            $page = VerificationPage::next($source, $target, $snapshot->source_cursor, $snapshot->target_cursor, 500);
        } catch (Throwable $failure) {
            $cause = $failure instanceof ReadFailure ? $failure->cause : ProviderFailureClassifier::exception($failure);
            $this->coordinator->withRun($layout, $uuid, function (FailoverState $state, Adoption $run) use ($snapshot, $cause, $layout, $started): void {
                if ($run->revision !== $snapshot->revision || $run->status !== 'verifying') {
                    return;
                }
                $dependencies = [$layout->source->disk, $layout->target->disk];
                if ($cause === ProviderFailure::Unavailable) {
                    foreach ($dependencies as $backend) {
                        ProviderRecovery::suspend($run->logical_disk, $backend, $started);
                    }
                } elseif ($cause === ProviderFailure::Throttled) {
                    ProviderRecovery::throttled($run->logical_disk, $dependencies, $started);
                } else {
                    $this->block($run);
                }
            });

            return false;
        }
        if ($page->complete) {
            return $this->finish($layout, $snapshot);
        }

        $this->coordinator->withRun($layout, $uuid, function (FailoverState $state, Adoption $run) use ($layout, $snapshot, $page): void {
            if (! $this->current($state, $run, $snapshot)) {
                return;
            }
            $rows = [];
            $bytes = 0;
            $now = now();
            $sourceCursor = $page->sourceCursor;
            $targetCursor = $page->targetCursor;
            foreach ($page->pairs as ['path' => $path, 'source' => $source, 'target' => $target]) {
                if (! $layout->accepts($path, $source) || $source->size > AdoptionCoordinator::MAX_BYTES) {
                    $this->block($run);

                    return;
                }
                if ($rows !== [] && $bytes + $source->size > AdoptionCoordinator::MAX_BYTES) {
                    $sourceCursor = $targetCursor = $rows[array_key_last($rows)]['path'];
                    break;
                }
                $bytes += $source->size;
                $rows[] = ['adoption_uuid' => $run->uuid, 'path' => $path, 'path_hash' => hash('sha256', $path),
                    'size' => $source->size, 'etag' => $source->etag, 'target_etag' => $target->etag,
                    'created_at' => $now, 'updated_at' => $now];
            }
            if ($rows !== []) {
                AdoptionItem::query()->insert($rows);
            }
            $run->source_cursor = $sourceCursor;
            $run->target_cursor = $targetCursor;
            $run->revision++;
            $run->save();
        });

        return false;
    }

    private function finish(AdoptionLayout $layout, Adoption $snapshot): bool
    {
        $disk = $snapshot->logical_disk;
        // The disk has been write-frozen throughout. Keep the aggregate outside the cutover lock.
        $expected = ObjectState::query()->useWritePdo()->where('logical_disk', $disk)
            ->where('desired_state', DesiredObjectState::Present)->count();

        return $this->locks->run($disk, function (Lock $lock) use ($layout, $snapshot, $expected): bool {
            $completed = false;
            $this->coordinator->withRun($layout, $snapshot->uuid, function (FailoverState $state, Adoption $run) use ($layout, $lock, $snapshot, $expected, &$completed): void {
                $completed = false;
                if (! $this->current($state, $run, $snapshot) || AdoptionItem::query()->where('adoption_uuid', $run->uuid)->exists()) {
                    return;
                }
                if (! $run->discovery_complete || $run->verified_count !== $expected || $run->verified_count !== $run->discovered_count
                    || $run->verified_bytes !== $run->discovered_bytes || $run->completed_count !== $expected
                    || $run->completed_bytes !== $run->verified_bytes || $this->outbox->hasUnfinishedWork($run->logical_disk)) {
                    $this->block($run);

                    return;
                }
                $state->adoption_uuid = null;
                $state->adopted_namespace = $layout->namespaceFingerprint;
                $state->recovery_checkpoint = null;
                $state->epoch++;
                $state->fallback_ready = true;
                $state->last_verified_epoch = $state->epoch;
                $state->last_verified_at = CarbonImmutable::now();
                $state->save();
                $run->status = 'completed';
                $run->revision++;
                $run->save();
                $this->locks->assertOwned($lock, $run->logical_disk);
                $completed = true;
            });

            return $completed;
        });
    }

    public static function reset(Adoption $run): void
    {
        AdoptionItem::query()->where('adoption_uuid', $run->uuid)->whereNotNull('target_etag')->delete();
        $run->verification_started_at = null;
        $run->source_cursor = $run->target_cursor = null;
        $run->verified_count = $run->verified_bytes = 0;
    }

    private function current(FailoverState $state, Adoption $run, Adoption $snapshot): bool
    {
        return $run->status === 'verifying' && $run->revision === $snapshot->revision
            && $this->healthy($state, $run) && $this->continuous($state, $run);
    }

    private function healthy(FailoverState $state, Adoption $run): bool
    {
        // A scheduled sweep can overlap the same minute's probes every time.
        // Record the handoff under the disk lock so probe completion cannot miss it.
        $run->waiting_for_probe = $state->preferred_probing || $state->fallback_probing;
        if ($run->isDirty('waiting_for_probe')) {
            $run->save();
        }
        $now = CarbonImmutable::now();

        return ! $run->waiting_for_probe
            && ProviderRecovery::stable($state, BackendRole::Preferred, $now)
            && ProviderRecovery::stable($state, BackendRole::Fallback, $now);
    }

    private function continuous(FailoverState $state, Adoption $run): bool
    {
        return $run->verification_started_at !== null
            && $state->preferred_stable_since?->lessThanOrEqualTo($run->verification_started_at)
            && $state->fallback_stable_since?->lessThanOrEqualTo($run->verification_started_at);
    }

    private function block(Adoption $run): void
    {
        $run->status = 'blocked';
        $run->blocked_reason = 'verification_failed';
        $run->revision++;
        $run->save();
    }
}
