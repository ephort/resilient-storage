<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Ephort\ResilientStorage\Adoption\AdoptionAssessment;
use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\AdoptionPreflight;
use Ephort\ResilientStorage\Adoption\S3BucketReader;
use Ephort\ResilientStorage\Enums\RecoveryPhase;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Replication\RcloneConfigurationFactory;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Illuminate\Console\Command;
use Throwable;

final class AdoptCommand extends Command
{
    protected $signature = 'resilient-storage:adopt {disk}
        {--dry-run : Inspect S3 inventories, object headers and tags without changing storage or state}
        {--verify-content : Also download and hash supported objects during assessment}
        {--pause : Stop new adoption work while keeping the disk write freeze}
        {--resume : Continue a paused adoption}
        {--retry-failed : Recheck blocked work after remediation}
        {--yes : Confirm the write freeze, provider capabilities and metadata changes}';

    protected $description = 'Assess, start or control adoption of existing S3 objects';

    public function handle(
        RcloneConfigurationFactory $remotes,
        PhysicalDiskFactory $disks,
        StorageStateManager $states,
    ): int {
        $actions = array_filter(['dry-run', 'pause', 'resume', 'retry-failed'], fn ($name) => $this->option($name) === true);
        if (count($actions) > 1 || ($this->option('verify-content') && ! $this->option('dry-run'))
            || ($this->option('yes') && ($this->option('dry-run') || $this->option('pause')))) {
            $this->error('Choose one action. Use --verify-content only with --dry-run and --yes only for start, resume or retry.');

            return self::INVALID;
        }
        if (! $this->option('dry-run')) {
            return $this->control(reset($actions) ?: 'start', $remotes, $states);
        }

        $this->warn('Pause external writers, sync tools and lifecycle changes before adoption. Concurrent changes may be missed.');
        $verifyContent = (bool) $this->option('verify-content');
        if ($verifyContent) {
            $this->warn('Content verification downloads object data from both backends and may incur transfer charges.');
        }
        try {
            $disk = $this->argument('disk');
            if (! is_string($disk)) {
                return self::INVALID;
            }
            try {
                $layout = new AdoptionLayout($disk, $remotes);
            } catch (Throwable) {
                $this->error('Assessment requires private bucket-policy-managed S3 disks, distinct bucket names, normalized relative roots and a positive size limit.');

                return self::FAILURE;
            }
            $mapping = $layout->mapping;
            $state = $states->current($mapping->logicalDisk);
            if (($state->adoptedNamespace !== null && $state->adoptedNamespace !== $layout->namespaceFingerprint)
                || $state->preferredBackend !== $mapping->preferredBackend || $state->fallbackBackend !== $mapping->fallbackBackend
                || $state->activeBackend !== $mapping->preferredBackend || $state->recoveryPhase !== RecoveryPhase::Idle) {
                $this->error('Assessment requires the initialized mapping with the preferred backend active and recovery idle.');

                return self::FAILURE;
            }

            $primary = $layout->source;
            $fallback = $layout->target;
            try {
                $layout->assertExclusive();
            } catch (Throwable) {
                $this->error('Another logical disk may overlap this storage. Check bucket names and roots.');

                return self::FAILURE;
            }
            $this->line("Primary: {$primary->disk} | Fallback: {$fallback->disk}");
            $this->line($layout->writesEnabled
                ? 'Configured adoption policies: conditional-metadata on primary, create-only on fallback.'
                : 'Adoption write policies are disabled or incomplete.');
            $this->line('Adoption would replace primary metadata at each eligible key and create a new fallback copy.');
            $source = S3BucketReader::forRemote($primary, $disks);
            $target = S3BucketReader::forRemote($fallback, $disks);
            if (! $source->unversioned() || ! $target->unversioned()) {
                $this->error('Assessment requires two unversioned buckets. Suspended versioning is not supported.');

                return self::FAILURE;
            }
            $report = new AdoptionAssessment($source, $target, min($layout->maxSize, AdoptionCoordinator::MAX_BYTES), $verifyContent);
            $report->inspect($mapping->logicalDisk);
            $after = $states->current($mapping->logicalDisk);
            if ($state->epoch !== $after->epoch || $after->activeBackend !== $state->activeBackend
                || $after->recoveryPhase !== $state->recoveryPhase) {
                $this->error('Assessment incomplete. Disk routing changed during the scan.');

                return self::FAILURE;
            }
        } catch (Throwable) {
            // Provider exceptions can include credentials, object keys or continuation tokens.
            $this->error('Assessment incomplete. Check configuration, initialization, database, S3 versioning/list/read/tag access and concurrent changes.');

            return self::FAILURE;
        }

        $this->table(['Inventory (excluding reserved paths)', 'Observed'], [
            ['Primary objects', $report->primary],
            ['Primary bytes', $report->bytes],
            ['Fallback objects', $report->fallback],
            ['Primary-only candidates', $report->candidates],
            ['Candidate bytes', $report->candidateBytes],
            ['Tracked paths on both backends', $report->tracked],
            ['Tracked paths missing on primary', $report->missing],
            ['Untracked pairs requiring review', $report->matchingUntracked],
            ['Potential conflicts', $report->conflicts],
            ['Fallback-only objects', $report->fallbackOnly],
            ['Unsupported paths or sizes', $report->unsupported],
            ['Unsupported metadata or tags', $report->unsupportedMetadata],
            ['Reserved paths excluded', $report->reserved],
        ]);
        $this->line($verifyContent ? 'SHA-256 computed for inspected objects.' : 'Contents not downloaded. Use --verify-content to compare bytes.');
        $this->line('No changes made. Write capabilities and failover readiness were not verified.');

        return $report->conflicts + $report->fallbackOnly + $report->unsupported + $report->unsupportedMetadata
            + $report->matchingUntracked + $report->missing === 0 ? self::SUCCESS : self::FAILURE;
    }

    private function control(string $action, RcloneConfigurationFactory $remotes, StorageStateManager $states): int
    {
        $disk = $this->argument('disk');
        if (! is_string($disk) || $disk === '') {
            return self::INVALID;
        }
        try {
            $state = $states->current($disk);
            $uuid = $state->adoptionUuid;
            $coordinator = app(AdoptionCoordinator::class);
            if (($action === 'start') !== ($uuid === null)) {
                $this->error("Check the active run before proceeding: resilient-storage:adoption-status {$disk}");

                return self::FAILURE;
            }
            if ($action === 'pause' && $uuid !== null) {
                $coordinator->setPaused($disk, $uuid, true);
                $this->info('Adoption paused. In-flight requests may finish. Keep all writers paused.');

                return self::SUCCESS;
            }

            $layout = new AdoptionLayout($disk, $remotes);
            if (! $layout->writesEnabled) {
                $this->error('Explicit conditional-metadata and create-only backend policies are required. Use --dry-run for assessment.');

                return self::INVALID;
            }
            $run = null;
            if ($uuid !== null) {
                $run = Adoption::query()->useWritePdo()->where('logical_disk', $disk)->findOrFail($uuid);
                if ($run->fingerprint !== $layout->fingerprint || $run->epoch !== $state->epoch
                    || $run->status !== ($action === 'resume' ? 'paused' : 'blocked')) {
                    $this->error('Adoption mapping or phase does not match. Check adoption-status and restore the original configuration.');

                    return self::FAILURE;
                }
            }

            $this->line("Disk: {$disk} | Primary: {$layout->source->disk} (conditional-metadata) | Fallback: {$layout->target->disk} (create-only)");
            $this->warn('Adoption replaces primary metadata at existing keys, creates fallback copies and downloads both copies for verification. Charges may apply.');
            $this->warn('Writes through this disk and failover are disabled until verification completes. Pause external writers, sync tools and lifecycle changes on both buckets.');
            $this->warn('You are responsible for coordinating all writers. Direct changes can be missed or replicated incorrectly and bypass tracking after adoption.');
            $this->warn('Confirm both providers enforce the configured conditions, all processes are upgraded, workers restarted and monitoring and sweeps running.');
            if (! $this->option('yes') && (! $this->input->isInteractive() || ! $this->confirm('Proceed with adoption?', false))) {
                $this->error('No changes made. Explicit confirmation is required.');

                return self::FAILURE;
            }
            try {
                app(AdoptionPreflight::class)->check($layout);
            } catch (Throwable) {
                $this->error('Adoption preflight failed. Run resilient-storage:diagnose --no-probe. Check migrations, Redis workers, S3 SDK, bucket isolation, versioning and list access.');

                return self::FAILURE;
            }
            if ($run === null) {
                $coordinator->start($disk, $state->epoch, $layout->fingerprint);
            } elseif ($action === 'resume') {
                $coordinator->setPaused($disk, $run->uuid, false, $run->revision);
            } else {
                $coordinator->retryFailed($disk, $run->uuid, $run->revision);
            }
        } catch (Throwable) {
            $this->error('Cannot change adoption state. Check initialization, backend health, mapping, pending work and adoption-status.');

            return self::FAILURE;
        }
        $this->info("Adoption running. Keep writers paused and check resilient-storage:adoption-status {$disk}.");

        return self::SUCCESS;
    }
}
