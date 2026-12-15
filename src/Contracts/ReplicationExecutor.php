<?php

namespace Ephort\ResilientStorage\Contracts;

use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;

interface ReplicationExecutor
{
    public function inspectObjectIdentity(string $disk, string $path): ObjectIdentityResult;

    public function copyObject(
        string $sourceDisk,
        string $targetDisk,
        string $path,
        ReplicationIdentity $expectedIdentity,
    ): ReplicationResult;

    public function deleteObject(
        string $targetDisk,
        string $path,
        int $expectedGeneration,
    ): ReplicationResult;

    public function verifyOneWay(
        string $sourceDisk,
        string $targetDisk,
        ReplicationScope $scope,
    ): ReplicationResult;
}
