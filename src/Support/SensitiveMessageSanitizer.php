<?php

namespace Ephort\ResilientStorage\Support;

final class SensitiveMessageSanitizer
{
    /** @param list<string> $physicalDisks */
    public function forDisks(string $message, array $physicalDisks, string $fallback): string
    {
        $sensitiveValues = [];

        foreach (array_unique($physicalDisks) as $physicalDisk) {
            $configuration = config("filesystems.disks.{$physicalDisk}", []);

            if (is_array($configuration)) {
                $sensitiveValues = [...$sensitiveValues, ...$this->sensitiveValues($configuration)];
            }
        }

        $message = str_replace(array_unique($sensitiveValues), '[redacted]', $message);
        $message = preg_replace(
            '/(?i)(access[_ -]?key(?:[_ -]?id)?|secret(?:[_ -]?access[_ -]?key)?|session[_ -]?token|password)\s*[=:]\s*\S+/',
            '$1=[redacted]',
            $message,
        ) ?? '';
        $message = trim(preg_replace('/\s+/', ' ', $message) ?? '');

        return $message === '' ? $fallback : substr($message, 0, 1000);
    }

    /**
     * @param  array<array-key, mixed>  $configuration
     * @return list<string>
     */
    private function sensitiveValues(array $configuration): array
    {
        $values = [];

        foreach ($configuration as $key => $value) {
            if (is_array($value)) {
                $values = [...$values, ...$this->sensitiveValues($value)];

                continue;
            }

            if (is_string($key)
                && preg_match('/key|secret|token|password|credential/i', $key) === 1
                && is_scalar($value)
                && (string) $value !== '') {
                $values[] = (string) $value;
            }
        }

        return $values;
    }
}
