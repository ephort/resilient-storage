<?php

// A local CLI stand-in, not an S3 emulator. Each invocation is a real child
// process. Only this test-owned child is signaled; no external services are used.
$command = $argv[1];
$signalFile = $directory.'/signal.json';
$interruption = is_file($signalFile)
    ? json_decode(file_get_contents($signalFile), true, flags: JSON_THROW_ON_ERROR)
    : null;
$interrupt = function (bool $afterWrite) use ($command, $interruption, $signalFile): void {
    if ($interruption === null || $interruption['command'] !== $command
        || $interruption['after_write'] !== $afterWrite) {
        return;
    }

    unlink($signalFile);
    posix_kill(getmypid(), $interruption['signal']);
};
$fileFor = function (string $location) use ($directory): string {
    if (! preg_match('~^(source|target):bucket/([a-zA-Z0-9/._-]+)$~D', $location, $match)
        || str_contains($match[2], '..')) {
        throw new RuntimeException('Unexpected fixture location.');
    }

    return $directory.'/'.$match[1].'/bucket/'.$match[2];
};
$interrupt(false);

switch ($command) {
    case 'hashsum':
        $file = $fileFor($argv[3]);
        if (! is_file($file)) {
            fwrite(STDERR, 'object not found');
            exit(3);
        }
        echo hash_file('sha256', $file)."  object\n";
        break;

    case 'copyto':
        $source = $fileFor($argv[2]);
        $target = $fileFor($argv[3]);
        if (! is_dir(dirname($target))) {
            mkdir(dirname($target), 0700, true);
        }
        copy($source, $target);
        $metadata = [];
        foreach ($argv as $index => $argument) {
            if ($argument === '--metadata-set') {
                [$key, $value] = explode('=', $argv[$index + 1], 2);
                $metadata[$key] = $value;
            }
        }
        file_put_contents($target.'.metadata.json', json_encode($metadata, JSON_THROW_ON_ERROR));
        // A signal during promotion leaves real bytes and identity behind.
        // Ignore the staging copy when testing an uncertain final write.
        if (! str_contains($argv[3], '/.resilient-storage/')) {
            $interrupt(true);
        }
        break;

    case 'lsjson':
        $file = $fileFor($argv[2]);
        echo is_file($file)
            ? json_encode([
                'Metadata' => json_decode(file_get_contents($file.'.metadata.json'), true, flags: JSON_THROW_ON_ERROR),
                'MimeType' => 'text/plain',
            ], JSON_THROW_ON_ERROR)
            : 'null';
        break;

    case 'deletefile':
        $file = $fileFor($argv[2]);
        foreach ([$file, $file.'.metadata.json'] as $candidate) {
            if (is_file($candidate)) {
                unlink($candidate);
            }
        }
        $interrupt(true);
        break;

    default:
        throw new RuntimeException('Unexpected fixture command.');
}
