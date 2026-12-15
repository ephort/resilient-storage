<?php

namespace Ephort\ResilientStorage\Filesystem;

final readonly class TemporaryFilePruneResult
{
    public function __construct(
        public int $files,
        public int $bytes,
        public int $failures,
    ) {}
}
