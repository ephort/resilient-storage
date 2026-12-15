<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Filesystem\Filesystem;
use Throwable;

final class InstallCommand extends Command
{
    protected $signature = 'resilient-storage:install';

    protected $description = 'Prepare the spool and explain prerequisites without copying application files';

    public function handle(Filesystem $files): int
    {
        try {
            $path = config('resilient-storage.spool.path');

            if (! is_string($path) || $path === '') {
                $this->components->error('Set resilient-storage.spool.path to a local working directory, then rerun resilient-storage:install.');

                return self::FAILURE;
            }

            $files->ensureDirectoryExists($path, 0750);

            if (! is_writable($path)) {
                $this->components->error('The spool directory must be writable by the application and workers.');

                return self::FAILURE;
            }
        } catch (Throwable) {
            $this->components->error('Setup failed. Check config, migration, and spool directory permissions and rerun resilient-storage:install.');

            return self::FAILURE;
        }

        $this->components->info('Spool directory prepared; existing files preserved. No configuration or migrations copied.');
        $this->line('Next steps (see vendor/ephort/resilient-storage/docs/native-bootstrap.md):');
        $this->line('1. Configure two physical disks, one resilient logical disk, and shared locks; verify private bucket policies or explicitly override the visibility profile.');
        $this->line('2. Run: php artisan migrate (package migrations are loaded automatically)');
        $this->line('3. Run: php artisan resilient-storage:initialize');
        $this->line('4. Run: php artisan resilient-storage:diagnose --no-probe');
        $this->line('5. Supervise resilient-storage:work and resilient-storage:work --role=health; opt into package maintenance and run Laravel\'s scheduler.');
        $this->line('   Set RESILIENT_STORAGE_MAINTENANCE_ENABLED=true only after reviewing shared scheduler locks and removing duplicate manual events.');
        $this->line('   Redis and rclone 1.70.0+ are required by the standard worker/executor configuration.');
        $this->line('6. Plan existing-file onboarding, test application access, and run resilient-storage:verify {disk} before enabling failover.');
        $this->components->warn('No migrations executed, credentials written, application disks changed, or failover settings enabled. If config is cached, rebuild it after configuration changes.');

        return self::SUCCESS;
    }
}
