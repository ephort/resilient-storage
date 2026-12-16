<?php

namespace Ephort\ResilientStorage\Console\Commands;

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Enums\BackendRole;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Events\StorageVerificationFailed;
use Ephort\ResilientStorage\Replication\ReplicationResult;
use Ephort\ResilientStorage\Replication\ReplicationScope;
use Ephort\ResilientStorage\State\StateTransitionResult;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Ephort\ResilientStorage\Support\LogicalDiskMutationLock;
use Ephort\ResilientStorage\Support\SensitiveMessageSanitizer;
use Illuminate\Cache\Lock as CacheLock;
use Illuminate\Console\Command;
use Illuminate\Contracts\Events\Dispatcher as EventDispatcher;

final class VerifyCommand extends Command
{
    protected $signature = 'resilient-storage:verify {disk : Logical disk} {--prefix= : Restrict verification to a prefix}';

    protected $description = 'Verify one-way consistency between a logical disk\'s physical backends';

    public function handle(
        ReplicationExecutor $executor,
        StorageStateManager $states,
        LogicalDiskMutationLock $mutationLock,
        EventDispatcher $events,
        SensitiveMessageSanitizer $sanitizer,
    ): int {
        $argument = $this->argument('disk');

        if (! is_string($argument) || $argument === '') {
            $this->components->error('A logical disk name is required.');

            return self::FAILURE;
        }

        $logicalDisk = $argument;
        $mapping = LogicalDiskMapping::fromConfig($logicalDisk);
        $state = $states->current($logicalDisk);
        if ($state->adoptionUuid !== null) {
            $this->error('Verification is unavailable during adoption. Check resilient-storage:adoption-status.');

            return self::FAILURE;
        }
        if (! AdoptionLayout::matchesNamespace($logicalDisk, $state->adoptedNamespace)) {
            $this->error('Restore the adopted storage mapping before verifying this disk.');

            return self::FAILURE;
        }
        $source = $state->activeBackend;
        $target = $mapping->oppositeOf($source);
        $prefix = $this->option('prefix');
        $scope = new ReplicationScope(is_string($prefix) ? trim($prefix, '/') : '');
        $verify = fn () => $executor->verifyOneWay(
            sourceDisk: $source,
            targetDisk: $target,
            scope: $scope,
        );
        $fullPreferredVerification = $source === $mapping->preferredBackend && $scope->prefix === '';
        if ($fullPreferredVerification) {
            /** @var array{0: ReplicationResult, 1: StateTransitionResult|null} $verification */
            $verification = $mutationLock->run($logicalDisk, function (CacheLock $lock) use ($verify, $states, $mapping, $state, $mutationLock, $logicalDisk): array {
                $result = $verify();

                if (! $result->successful) {
                    return [$result, null];
                }

                $mutationLock->assertOwned($lock, $logicalDisk);

                return [
                    $result,
                    $states->recordFallbackVerificationSucceeded(
                        mapping: $mapping,
                        expectedEpoch: $state->epoch,
                        at: CarbonImmutable::now(),
                    ),
                ];
            });
            [$result, $transition] = $verification;
        } else {
            $result = $verify();
            $transition = null;
        }

        $message = $sanitizer->forDisks(
            message: $result->message,
            physicalDisks: [$source, $target],
            fallback: $result->successful ? 'Storage verification succeeded.' : 'Storage verification failed.',
        );

        if (! $result->successful) {
            $events->dispatch(new StorageVerificationFailed(
                logicalDisk: $logicalDisk,
                backendRole: $target === $mapping->preferredBackend ? BackendRole::Preferred : BackendRole::Fallback,
                epoch: $state->epoch,
                operationUuid: null,
                context: [
                    'reason' => $message,
                    'retryable' => $result->retryable,
                    'scope' => $scope->prefix === '' ? 'full' : 'prefix',
                ],
            ));
            $this->components->error($message);

            return self::FAILURE;
        }

        if ($fullPreferredVerification) {
            if (! $transition instanceof StateTransitionResult
                || $transition->outcome !== StateTransitionOutcome::Applied) {
                $this->components->error('Verification completed, but durable readiness state changed concurrently.');

                return self::FAILURE;
            }
        }

        $this->components->info($message);

        return self::SUCCESS;
    }
}
