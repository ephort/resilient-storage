<?php

namespace Ephort\ResilientStorage\Tests\Support;

use Illuminate\Filesystem\Filesystem;
use Illuminate\Process\Factory;
use Illuminate\Process\PendingProcess;
use Illuminate\Support\Facades\Process;
use RuntimeException;

final class RcloneProcessFixture
{
    public readonly string $directory;

    private readonly Factory $originalFactory;

    public function __construct()
    {
        $this->directory = sys_get_temp_dir().'/resilient-process-'.bin2hex(random_bytes(8));
        mkdir($this->directory, 0700);
        $script = dirname(__DIR__).'/Fixtures/rclone-process.php';
        file_put_contents(
            $this->directory.'/rclone',
            "<?php\n\$directory = __DIR__;\nrequire ".var_export($script, true).";\n",
        );
        chmod($this->directory.'/rclone', 0700);
        $this->originalFactory = Process::getFacadeRoot();
        // Redirect the command to an absolute, test-owned executable. Do not
        // depend on PATH or permit an installed rclone to contact real services.
        // The returned result/exception comes from a real Laravel child process.
        Process::fake(function (PendingProcess $process) {
            if (! is_array($process->command) || $process->command[0] !== 'rclone') {
                throw new RuntimeException('Unexpected fixture process.');
            }

            return (new Factory)
                ->env($process->environment)
                ->timeout($process->timeout)
                ->idleTimeout($process->idleTimeout)
                ->run([PHP_BINARY, $this->directory.'/rclone', ...array_slice($process->command, 1)]);
        });
        Process::preventStrayProcesses();
    }

    public function signalOn(string $command, int $signal = 15, bool $afterWrite = false): void
    {
        file_put_contents($this->directory.'/signal.json', json_encode([
            'command' => $command,
            'signal' => $signal,
            'after_write' => $afterWrite,
        ], JSON_THROW_ON_ERROR));
    }

    public function putSource(string $path, string $contents): void
    {
        $file = $this->directory.'/source/bucket/'.$path;
        (new Filesystem)->ensureDirectoryExists(dirname($file));
        file_put_contents($file, $contents);
    }

    public function targetContents(string $path): ?string
    {
        $file = $this->directory.'/target/bucket/'.$path;

        return is_file($file) ? file_get_contents($file) : null;
    }

    /** @return array<string, string> */
    public function targetMetadata(string $path): array
    {
        return json_decode(
            file_get_contents($this->directory.'/target/bucket/'.$path.'.metadata.json'),
            true,
            flags: JSON_THROW_ON_ERROR,
        );
    }

    public function close(): void
    {
        Process::swap($this->originalFactory);
        (new Filesystem)->deleteDirectory($this->directory);
    }
}
