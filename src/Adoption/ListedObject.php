<?php

namespace Ephort\ResilientStorage\Adoption;

final readonly class ListedObject
{
    public function __construct(
        public int $size,
        public ?string $etag,
    ) {}

    public function hasCondition(): bool
    {
        return $this->etag !== null && preg_match('/^"[^"\x00-\x1f\x7f]+"$/D', $this->etag) === 1;
    }
}
