<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\StateTransitionOutcome;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Models\FailoverState;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Ephort\ResilientStorage\State\ReplicationOutbox;
use Ephort\ResilientStorage\State\StorageStateManager;
use Ephort\ResilientStorage\Support\LogicalDiskMapping;
use Illuminate\Support\Str;

beforeEach(function (): void {
    config()->set('resilient-storage.locks.store', 'array');
    $this->migratePackageDatabase();

    $this->mapping = LogicalDiskMapping::fromArray('documents', [
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
    ]);
    $this->states = app(StorageStateManager::class);
    $this->epoch = $this->states->initialize($this->mapping)->epoch;
    FailoverState::query()->where('logical_disk', 'documents')->update(['adoption_uuid' => (string) Str::uuid()]);
});

it('rejects fallback promotion and verification without changing the adopting disk', function (): void {
    $before = $this->states->current('documents');

    expect($this->states->setFallbackReady($this->mapping, $this->epoch, true)->outcome)
        ->toBe(StateTransitionOutcome::InvalidPhase)
        ->and($this->states->recordFallbackVerificationSucceeded($this->mapping, $this->epoch, CarbonImmutable::now())->outcome)
        ->toBe(StateTransitionOutcome::InvalidPhase)
        ->and($this->states->current('documents'))->toEqual($before);
});

it('rejects failover even when ready but permits clearing readiness during adoption', function (): void {
    FailoverState::query()->where('logical_disk', 'documents')->update(['fallback_ready' => true]);

    expect($this->states->failOver($this->mapping, $this->epoch)->outcome)->toBe(StateTransitionOutcome::InvalidPhase)
        ->and($this->states->current('documents')->activeBackend)->toBe($this->mapping->preferredBackend)
        ->and($this->states->setFallbackReady($this->mapping, $this->epoch, false)->outcome)->toBe(StateTransitionOutcome::Applied)
        ->and($this->states->current('documents')->fallbackReady)->toBeFalse();
});

it('checks the epoch before rejecting transitions during adoption', function (): void {
    $stale = $this->epoch - 1;

    expect($this->states->setFallbackReady($this->mapping, $stale, true)->outcome)->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($this->states->recordFallbackVerificationSucceeded($this->mapping, $stale, CarbonImmutable::now())->outcome)
        ->toBe(StateTransitionOutcome::StaleEpoch)
        ->and($this->states->failOver($this->mapping, $stale)->outcome)->toBe(StateTransitionOutcome::StaleEpoch);
});

it('blocks mutation intent and the provider callback during adoption', function (ReplicationOperationType $type): void {
    expect(fn () => app(ReplicationOutbox::class)->withPreparedMutation(
        mapping: $this->mapping,
        path: 'report.txt',
        type: $type,
        checksum: $type === ReplicationOperationType::Copy ? hash('sha256', 'report') : null,
        objectMetadata: [],
        at: CarbonImmutable::now(),
        callback: fn () => $this->fail('Provider callback ran during adoption.'),
    ))->toThrow(InvalidStorageConfigurationException::class, 'adoption')
        ->and(ObjectState::query()->count())->toBe(0)
        ->and(ReplicationOperation::query()->count())->toBe(0);
})->with([ReplicationOperationType::Copy, ReplicationOperationType::Delete]);
