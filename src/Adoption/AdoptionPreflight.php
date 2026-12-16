<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\Support\PhysicalDiskFactory;
use Ephort\ResilientStorage\Support\WorkerConfiguration;
use Illuminate\Contracts\Console\Kernel;
use Illuminate\Contracts\Queue\Factory;
use Illuminate\Queue\RedisQueue;
use RuntimeException;
use Symfony\Component\Console\Output\NullOutput;

/** Bounded checks only. The operator must independently establish server-side conditional write support. */
class AdoptionPreflight
{
    public function __construct(
        private readonly Kernel $console,
        private readonly Factory $queues,
        private readonly WorkerConfiguration $workers,
        private readonly PhysicalDiskFactory $disks,
        private readonly SourcePreparation $source,
        private readonly CreateOnlyReplica $target,
    ) {}

    public function check(AdoptionLayout $layout): void
    {
        $layout->assertExclusive();
        $state = new FailoverState;
        $connection = $state->getConnection();
        $schema = $connection->getSchemaBuilder();
        if (! $layout->writesEnabled || $connection->getDriverName() !== 'mysql'
            || ! $schema->hasColumns($state->getTable(), ['adoption_uuid', 'adopted_namespace', 'recovery_checkpoint'])
            || ! $schema->hasColumn((new ReplicationOperation)->getTable(), 'adoption_uuid')
            || ! $schema->hasColumns((new Adoption)->getTable(), ['verification_started_at', 'waiting_for_probe'])
            || ! $schema->hasColumn((new AdoptionItem)->getTable(), 'target_etag')
            || $this->console->call('resilient-storage:diagnose', ['--no-probe' => true], new NullOutput) !== 0) {
            throw new RuntimeException('Adoption prerequisites missing.');
        }
        foreach (['replication', 'health'] as $role) {
            $worker = $this->workers->forRole($role);
            $queue = $this->queues->connection($worker['connection']);
            $retry = config("queue.connections.{$worker['connection']}.retry_after");
            if (! $queue instanceof RedisQueue || ! is_int($retry) || $retry <= $worker['timeout']) {
                throw new RuntimeException('Invalid storage worker configuration.');
            }
            $queue->size($worker['queue']);
        }

        $this->source->conditionalCopy($layout->source->disk);
        $this->target->conditionalPut($layout);
        foreach ([$layout->source, $layout->target] as $remote) {
            $reader = S3BucketReader::forRemote($remote, $this->disks);
            if (! $reader->unversioned()) {
                throw new RuntimeException('Unsupported bucket configuration.');
            }
            $reader->page(null, 1);
        }
    }
}
