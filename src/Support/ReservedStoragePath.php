<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;

final class ReservedStoragePath
{
    public const ROOT = '.resilient-storage';

    public static function healthProbePrefix(): string
    {
        $configured = config('resilient-storage.health.probe_prefix', self::ROOT.'/probes');
        $prefix = is_string($configured) ? trim($configured, '/') : '';

        if ($prefix !== self::ROOT && ! str_starts_with($prefix, self::ROOT.'/')) {
            throw new InvalidStorageConfigurationException(
                'The health probe prefix must be within the reserved [.resilient-storage] namespace.',
            );
        }

        return $prefix;
    }

    public static function contains(string $path): bool
    {
        $path = trim($path, '/');

        return $path === self::ROOT || str_starts_with($path, self::ROOT.'/');
    }
}
