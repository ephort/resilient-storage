<?php

namespace Ephort\ResilientStorage\Replication;

final readonly class ReplicationScope
{
    public function __construct(public string $prefix = '') {}
}
