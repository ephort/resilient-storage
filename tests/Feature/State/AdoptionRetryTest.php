<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set([
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->mock(FilesystemManager::class)->shouldNotReceive('build');
    $this->coordinator = app(AdoptionCoordinator::class);
    $this->runRecord = $this->coordinator->start('documents', FailoverState::sole()->epoch);
    $this->item = function (string $path, array $attributes = []): AdoptionItem {
        $item = new AdoptionItem;
        $item->forceFill($attributes + [
            'adoption_uuid' => $this->runRecord->uuid, 'path' => $path, 'path_hash' => hash('sha256', $path),
            'size' => 3, 'etag' => '"src"', 'status' => 'failed',
        ])->save();

        return $item;
    };
    $this->retry = fn () => $this->coordinator->retryFailed('documents', $this->runRecord->uuid);
    $this->retryBlocked = function (string $reason, array $progress = []): void {
        $run = $this->runRecord;
        $run->forceFill(['status' => 'blocked', 'blocked_reason' => $reason, 'revision' => 7] + $progress)->save();

        ($this->retry)();

        $state = FailoverState::sole();
        expect($run->refresh()->status)->toBe('running')->and($run->blocked_reason)->toBeNull()
            ->and($run->revision)->toBe(8)->and($state->adoption_uuid)->toBe($run->uuid)
            ->and($state->epoch)->toBe($run->epoch)->and($state->fallback_ready)->toBeFalse();
    };
});

it('returns a failed inspection to the pending queue', function (): void {
    $item = ($this->item)('doc');

    ($this->retryBlocked)('inspection_failed', ['discovered_count' => 1, 'discovered_bytes' => 3]);

    expect($item->refresh()->status)->toBe('pending')->and($item->operation_uuid)->toBeNull()
        ->and($item->lease_token)->toBeNull()->and($item->lease_expires_at)->toBeNull()
        ->and($this->coordinator->claim('documents', $this->runRecord->uuid)?->id)->toBe($item->id);
});

it('returns failed preparation to inspected with the original pinned intent', function (): void {
    $item = ($this->item)('doc', [
        'operation_uuid' => Str::uuid()->toString(), 'checksum' => hash('sha256', 'abc'),
        'attributes_hash' => hash('sha256', 'attributes'),
    ]);
    $identity = $item->only(['operation_uuid', 'checksum', 'attributes_hash', 'path', 'path_hash', 'size', 'etag']);

    ($this->retryBlocked)('preparation_failed', ['discovered_count' => 1, 'discovered_bytes' => 3]);

    expect($item->refresh()->status)->toBe('inspected')->and($item->only(array_keys($identity)))->toBe($identity)
        ->and($item->lease_token)->toBeNull()->and($item->lease_expires_at)->toBeNull();
});

it('restarts verification from scratch and deletes only this run’s temporary verification items', function (): void {
    $other = $this->runRecord->replicate();
    $other->uuid = Str::uuid()->toString();
    $other->logical_disk = 'archive';
    $other->save();
    $foreign = ($this->item)('doc', ['adoption_uuid' => $other->uuid, 'target_etag' => '"other"']);
    $ordinary = ($this->item)('ordinary', ['status' => 'pending']);
    ($this->item)('doc', ['target_etag' => '"target"']);
    ($this->item)('next', ['target_etag' => '"next"', 'status' => 'pending']);
    $progress = [
        'cursor' => 'next', 'discovery_complete' => true, 'discovered_count' => 3, 'discovered_bytes' => 9,
        'completed_count' => 3, 'completed_bytes' => 9,
    ];

    ($this->retryBlocked)('verification_failed', $progress + [
        'verification_started_at' => now()->subMinute(), 'source_cursor' => 'next', 'target_cursor' => 'doc',
        'verified_count' => 1, 'verified_bytes' => 3,
    ]);

    $run = $this->runRecord;
    expect($run->verification_started_at)->toBeNull()->and($run->source_cursor)->toBeNull()
        ->and($run->target_cursor)->toBeNull()->and($run->verified_count)->toBe(0)->and($run->verified_bytes)->toBe(0)
        ->and($run->only(array_keys($progress)))->toBe($progress)
        ->and(AdoptionItem::orderBy('id')->pluck('id')->all())->toBe([$foreign->id, $ordinary->id]);
});

it('resumes a failed listing at the last admitted cursor with its counters intact', function (): void {
    $progress = [
        'cursor' => 'folder/doc', 'discovery_complete' => false, 'discovered_count' => 4, 'discovered_bytes' => 23,
        'completed_count' => 3, 'completed_bytes' => 20,
    ];
    $item = ($this->item)('folder/doc', ['status' => 'pending']);

    ($this->retryBlocked)('listing_failed', $progress);

    expect($this->runRecord->only(array_keys($progress)))->toBe($progress)
        ->and(AdoptionItem::sole()->id)->toBe($item->id);
});

it('rejects a blocked run that no longer owns the disk', function (): void {
    $item = ($this->item)('doc');
    $run = $this->runRecord;
    $run->update(['status' => 'blocked', 'blocked_reason' => 'inspection_failed']);
    $owner = Str::uuid()->toString();
    FailoverState::sole()->forceFill(['adoption_uuid' => $owner])->save();

    expect($this->retry)->toThrow(RuntimeException::class, 'ownership')
        ->and($run->refresh()->status)->toBe('blocked')->and($run->blocked_reason)->toBe('inspection_failed')
        ->and($run->revision)->toBe(0)->and($item->refresh()->status)->toBe('failed')
        ->and(FailoverState::sole()->adoption_uuid)->toBe($owner);
});

it('rejects retry outside the blocked phase even with a retryable reason', function (string $status): void {
    $item = ($this->item)('doc');
    $run = $this->runRecord;
    $run->update(['status' => $status, 'blocked_reason' => 'inspection_failed']);

    expect($this->retry)->toThrow(RuntimeException::class)
        ->and($run->refresh()->status)->toBe($status)->and($run->blocked_reason)->toBe('inspection_failed')
        ->and($run->revision)->toBe(0)->and($item->refresh()->status)->toBe('failed')
        ->and(FailoverState::sole()->adoption_uuid)->toBe($run->uuid);
})->with(['running', 'paused', 'verifying', 'completed']);
