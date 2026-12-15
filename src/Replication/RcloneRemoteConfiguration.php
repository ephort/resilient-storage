<?php

namespace Ephort\ResilientStorage\Replication;

use Ephort\ResilientStorage\Enums\VisibilityStrategy;

final readonly class RcloneRemoteConfiguration
{
    /**
     * @param  array<string, string>  $environment
     * @param  list<string>  $sensitiveValues
     */
    public function __construct(
        public string $disk,
        public string $name,
        public string $bucket,
        public string $root,
        public VisibilityStrategy $visibilityStrategy,
        public ?string $fixedVisibility,
        public array $environment,
        public array $sensitiveValues,
    ) {}

    public function location(string $path = ''): string
    {
        $key = implode('/', array_filter([$this->root, ltrim($path, '/')], fn (string $part): bool => $part !== ''));

        return "{$this->name}:{$this->bucket}".($key === '' ? '' : "/{$key}");
    }
}
