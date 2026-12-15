<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Filesystem\TemporaryStreamSpool;
use Illuminate\Console\Command;

final class PruneTemporaryFilesCommand extends Command
{
    protected $signature = 'resilient-storage:prune-temp {--hours= : Minimum temporary-file age}';

    protected $description = 'Remove abandoned resilient-storage temporary files';

    public function handle(TemporaryStreamSpool $spool): int
    {
        $hours = is_numeric($this->option('hours'))
            ? max(1, (int) $this->option('hours'))
            : max(1, (int) config('resilient-storage.retention.temporary_file_hours', 24));
        $result = $spool->pruneOlderThan(CarbonImmutable::now()->subHours($hours));

        if ($result->failures > 0) {
            $this->components->error("Removed {$result->files} temporary file(s) using {$result->bytes} bytes; failed to remove {$result->failures} file(s).");

            return self::FAILURE;
        }

        $this->components->info("Removed {$result->files} temporary file(s) using {$result->bytes} bytes.");

        return self::SUCCESS;
    }
}
