<?php

namespace Ephort\ResilientStorage\Tests\Fixtures;

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Replication\ObjectIdentityResult;
use Ephort\ResilientStorage\Replication\ReplicationIdentity;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;

final class FakeReplicationExecutor implements ReplicationExecutor
{
    public function copyObject(
        string $sourceDisk,
        string $targetDisk,
        string $path,
        ReplicationIdentity $expectedIdentity,
    ): ReplicationResult {
        return ReplicationResult::success('Copied.');
    }

    public function deleteObject(string $targetDisk, string $path, int $expectedGeneration): ReplicationResult
    {
        return ReplicationResult::success('Deleted.');
    }

    public function verifyOneWay(
        string $sourceDisk,
        string $targetDisk,
        ReplicationScope $scope,
    ): ReplicationResult {
        return ReplicationResult::success('Verified.');
    }

    public function inspectObjectIdentity(string $disk, string $path): ObjectIdentityResult
    {
        return ObjectIdentityResult::absent();
    }
}
