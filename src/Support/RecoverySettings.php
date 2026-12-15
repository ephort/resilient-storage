<?php

namespace Ephort\ResilientStorage\Support;

use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;

final class RecoverySettings
{
    public const array DEFAULTS = [
        'recovery_threshold' => 5,
        'minimum_stable_seconds' => 300,
        'failback_stable_seconds' => 900,
        'max_probe_gap_seconds' => 120,
        'catch_up_concurrency' => 8,
    ];

    /** @return array<string, int> */
    public static function validated(): array
    {
        $settings = [];

        foreach (array_keys(self::DEFAULTS) as $key) {
            $value = config("resilient-storage.health.{$key}");
            $maximum = $key === 'catch_up_concurrency' ? 8 : 2_147_483_647;

            if (! is_int($value) || $value < 1 || $value > $maximum) {
                throw new InvalidStorageConfigurationException(
                    "resilient-storage.health.{$key} must be an integer between 1 and {$maximum}.",
                );
            }

            $settings[$key] = $value;
        }

        return $settings;
    }
}
