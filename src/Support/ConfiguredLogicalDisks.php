<?php

namespace Ephort\ResilientStorage\Support;

final class ConfiguredLogicalDisks
{
    /** @return list<string> */
    public function all(): array
    {
        $disks = config('filesystems.disks', []);

        if (! is_array($disks)) {
            return [];
        }

        $logicalDisks = [];

        foreach ($disks as $name => $configuration) {
            if (is_string($name) && is_array($configuration) && ($configuration['driver'] ?? null) === 'resilient') {
                $logicalDisks[] = $name;
            }
        }

        sort($logicalDisks);

        return $logicalDisks;
    }
}
