<?php

namespace Ephort\ResilientStorage\Support;

use Closure;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Exceptions\StorageObjectLockTimeoutException;
use Illuminate\Cache\Lock as CacheLock;
use Illuminate\Cache\Repository as CacheRepository;
use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\LockProvider;
use Illuminate\Contracts\Cache\LockTimeoutException;

final readonly class LogicalDiskMutationLock
{
    public function __construct(private CacheFactory $cache) {}

    public static function key(string $logicalDisk): string
    {
        $prefix = (string) config('resilient-storage.locks.prefix', 'resilient-storage');

        return $prefix.':logical-mutation:'.hash('sha256', $logicalDisk);
    }

    /**
     * @template T
     *
     * @param  Closure(CacheLock): T  $callback
     * @return T
     */
    public function run(string $logicalDisk, Closure $callback): mixed
    {
        $store = config('resilient-storage.locks.store');
        $repository = $this->cache->store(is_string($store) && $store !== '' ? $store : null);
        $lockProvider = $repository instanceof CacheRepository ? $repository->getStore() : null;

        if (! $lockProvider instanceof LockProvider) {
            throw new InvalidStorageConfigurationException('The configured cache store must support atomic locks.');
        }

        $ttl = max(1, (int) config('resilient-storage.locks.ttl_seconds', 420));
        $wait = max(0, (int) config('resilient-storage.locks.wait_seconds', 5));
        $processTimeout = max(1, (int) config('resilient-storage.timeouts.process', 300));

        if ($processTimeout + $wait >= $ttl) {
            throw new InvalidStorageConfigurationException('The process timeout and lock wait must complete before the mutation lock expires.');
        }

        try {
            $lock = $lockProvider->lock(self::key($logicalDisk), $ttl);

            if (! $lock instanceof CacheLock) {
                throw new InvalidStorageConfigurationException('The configured cache lock cannot verify lock ownership.');
            }

            return $lock->block($wait, fn (): mixed => $callback($lock));
        } catch (LockTimeoutException $exception) {
            throw new StorageObjectLockTimeoutException(
                "Timed out pausing mutations for logical disk [{$logicalDisk}].",
                previous: $exception,
            );
        }
    }

    public function assertOwned(CacheLock $lock, string $logicalDisk): void
    {
        if (! $lock->isOwnedByCurrentProcess()) {
            throw new StorageObjectLockTimeoutException(
                "Mutation lock ownership was lost for logical disk [{$logicalDisk}].",
            );
        }
    }
}
