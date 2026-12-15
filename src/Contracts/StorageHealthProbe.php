<?php

namespace Ephort\ResilientStorage\Contracts;

use Ephort\ResilientStorage\Health\HealthProbeResult;

interface StorageHealthProbe
{
    public function probe(string $physicalDisk): HealthProbeResult;
}
