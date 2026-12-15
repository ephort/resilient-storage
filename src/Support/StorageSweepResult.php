<?php

namespace Ephort\ResilientStorage\Support;

final readonly class StorageSweepResult
{
    public function __construct(
        public int $replicationJobsDispatched,
        public int $staleOperationsSuperseded,
        public int $abandonedOperationsCancelled,
        public int $recoveryJobsDispatched,
    ) {}
}
