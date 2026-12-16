<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Console\Command;
use Illuminate\Database\QueryException;

final class AdoptionStatusCommand extends Command
{
    protected $signature = 'resilient-storage:adoption-status {disk} {--json}';

    protected $description = 'Show adoption progress and recorded backend health for a logical disk';

    public function handle(): int
    {
        $disk = $this->argument('disk');
        if (! is_string($disk)) {
            return self::INVALID;
        }

        try {
            $state = FailoverState::query()->useWritePdo()->where('logical_disk', $disk)->first();
            if ($state === null) {
                return $this->failureReport('Logical disk is not initialized.');
            }

            $report = [
                'logical_disk' => $state->logical_disk,
                'preferred_suspended' => $state->preferred_suspended,
                'fallback_suspended' => $state->fallback_suspended,
                'fallback_ready' => $state->fallback_ready,
            ];

            if ($state->isAdopting()) {
                $adoption = Adoption::query()->useWritePdo()
                    ->where('logical_disk', $state->logical_disk)
                    ->whereKey($state->adoption_uuid)
                    ->first();

                if ($adoption === null) {
                    return $this->failureReport('Active adoption record missing for this disk. Check database consistency.');
                }

                $report += $this->progress($adoption);
            } else {
                $report['status'] = 'none';
                $report['suggestion'] = 'No active adoption. Use resilient-storage:adopt --dry-run to assess the disk.';
            }

            if ($state->preferred_suspended || $state->fallback_suspended) {
                $report['suggestion'] .= ' Check backend connectivity and monitor recovery.';
            }
        } catch (QueryException) {
            // Query errors can include bindings such as the active adoption UUID.
            return $this->failureReport('Cannot read adoption status. Check the database connection and migrations.');
        }

        if ($this->option('json')) {
            $this->line(json_encode($report, JSON_THROW_ON_ERROR));
        } else {
            foreach ($report as $field => $value) {
                $label = ucfirst(str_replace('_', ' ', $field));
                $display = is_bool($value) ? ($value ? 'yes' : 'no') : $value;
                $this->line($label.': '.$display.($field === 'progress_percent' ? '%' : ''));
            }
        }

        return self::SUCCESS;
    }

    /** @return array<string, bool|int|float|string> */
    private function progress(Adoption $adoption): array
    {
        $counts = AdoptionItem::query()->useWritePdo()
            ->where('adoption_uuid', $adoption->uuid)
            ->selectRaw('status, count(*) as total')
            ->groupBy('status')
            ->pluck('total', 'status');

        $progress = [
            'status' => $adoption->status,
            'epoch' => $adoption->epoch,
            'discovery_complete' => $adoption->discovery_complete,
            'discovered_count' => $adoption->discovered_count,
            'discovered_bytes' => $adoption->discovered_bytes,
            'completed_count' => $adoption->completed_count,
            'completed_bytes' => $adoption->completed_bytes,
            'verified_count' => $adoption->verified_count,
            'verified_bytes' => $adoption->verified_bytes,
        ];
        if ($adoption->discovery_complete) {
            $progress['progress_percent'] = $adoption->discovered_count === 0
                ? 100
                : round(100 * $adoption->completed_count / $adoption->discovered_count, 2);
        }

        foreach (['pending', 'processing', 'inspected', 'replicating', 'failed'] as $status) {
            $progress[$status] = (int) $counts->get($status, 0);
        }

        $progress['suggestion'] = match (true) {
            $adoption->status === 'blocked', $adoption->blocked_reason !== null, $progress['failed'] > 0 => match ($adoption->blocked_reason) {
                'listing_failed' => 'Check primary bucket access and listing permissions.',
                'unsupported_object', 'unsupported_metadata' => 'Check object paths, size limits and metadata compatibility.',
                'inspection_failed' => 'Check read permissions, object attributes and source stability.',
                'preparation_failed' => 'Check conditional metadata replacement support and the original source identity.',
                'replication_failed' => 'Check create-only support and existing fallback objects before retrying.',
                'conflicting_object' => 'Investigate conflicting objects and managed history. Keep external writers paused.',
                'verification_failed' => 'Check both inventories, managed history and outstanding replication work.',
                default => 'Investigate adoption failures and check backend access before proceeding.',
            },
            $adoption->status === 'paused' => 'Keep external writers paused until adoption resumes and completes.',
            $adoption->status === 'verifying' => 'Monitor verified counts and backend health. Keep external writers paused until verification finishes.',
            ! $adoption->discovery_complete => 'Keep external writers paused until discovery and adoption finish.',
            default => 'Keep external writers paused and monitor adoption until it finishes.',
        };

        return $progress;
    }

    private function failureReport(string $message): int
    {
        if ($this->option('json')) {
            $this->line(json_encode(['error' => $message], JSON_THROW_ON_ERROR));
        } else {
            $this->error($message);
        }

        return self::FAILURE;
    }
}
