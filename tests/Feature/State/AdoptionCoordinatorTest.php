<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    config()->set([
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'resilient-storage.spool.max_object_size' => 6 * 1024 ** 3,
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->client = Mockery::mock();
    $adapter = Mockery::mock(AwsS3V3Adapter::class);
    $adapter->allows('getClient')->andReturn($this->client);
    $this->mock(FilesystemManager::class)->allows('build')->andReturn($adapter);
    $this->coordinator = app(AdoptionCoordinator::class);
    $this->state = FailoverState::sole();
    $this->state->update(['fallback_ready' => true, 'last_verified_at' => now(), 'last_verified_epoch' => $this->state->epoch]);
    $this->runRecord = $this->coordinator->start('documents', $this->state->epoch);
    $this->page = fn (array $sizes) => collect(['IsTruncated' => false, 'Contents' => collect($sizes)
        ->map(fn ($size, $key) => ['Key' => 'files/'.$key, 'Size' => $size, 'ETag' => '"opaque"'])->values()->all()]);
});

it('requires both write policies before taking disk ownership', function (string $backend): void {
    config()->set("resilient-storage.adoption.backends.$backend", null);
    config()->set('filesystems.disks.more', config('filesystems.disks.documents'));
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    $state = FailoverState::where('logical_disk', 'more')->sole();
    $state->update(['fallback_ready' => true]);
    $epoch = $state->epoch;
    expect(fn () => $this->coordinator->start('more', $epoch))->toThrow(RuntimeException::class, 'write policies')
        ->and($state->refresh()->adoption_uuid)->toBeNull()
        ->and($state->epoch)->toBe($epoch)
        ->and($state->fallback_ready)->toBeTrue();
})->with(['first', 'second']);

it('blocks a permanently denied listing without losing the previous checkpoint', function (): void {
    $this->client->expects('listObjectsV2')->andReturn(($this->page)(['a' => 1]));
    $this->coordinator->discover('documents', $this->runRecord->uuid);
    $this->client->expects('listObjectsV2')->andThrow(new class extends RuntimeException
    {
        public function getAwsErrorCode(): string
        {
            return 'AccessDenied';
        }
    });
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect($this->runRecord->refresh()->status)->toBe('blocked')
        ->and($this->runRecord->blocked_reason)->toBe('listing_failed')
        ->and($this->runRecord->cursor)->toBe('a')
        ->and(AdoptionItem::sole()->status)->toBe('pending');
    Queue::assertNothingPushed();
});

it('invalidates verification and holds ownership even when paused', function (): void {
    $run = $this->runRecord;
    expect($run->epoch)->toBe($this->state->epoch + 1);
    $this->coordinator->setPaused('documents', $run->uuid, true);
    $this->state->refresh();
    expect($this->state->fallback_ready)->toBeFalse()
        ->and($this->state->last_verified_at)->toBeNull()
        ->and($this->state->last_verified_epoch)->toBeNull()
        ->and($this->state->adoption_uuid)->toBe($run->uuid)
        ->and(fn () => $this->coordinator->start('documents', $run->epoch))->toThrow(RuntimeException::class)
        ->and(Adoption::count())->toBe(1);
    $this->artisan('resilient-storage:verify documents')->expectsOutputToContain('unavailable during adoption')->assertFailed();
    $migration = require dirname(__DIR__, 3).'/database/migrations/2026_12_16_000008_add_resilient_storage_adoptions.php';
    expect(fn () => $migration->down())->toThrow(RuntimeException::class, 'Cannot roll back');
    Queue::assertNothingPushed();
});

it('preserves namespace evidence on rollback after adoption has completed', function (): void {
    $this->state->update(['adoption_uuid' => null, 'adopted_namespace' => hash('sha256', 'fixture')]);
    $migration = require dirname(__DIR__, 3).'/database/migrations/2026_12_16_000008_add_resilient_storage_adoptions.php';
    expect(fn () => $migration->down())->toThrow(RuntimeException::class, 'Cannot roll back');
    expect($this->state->refresh()->adopted_namespace)->toBe(hash('sha256', 'fixture'));
});

it('can dispatch checkpointed work when the next listing is interrupted', function (): void {
    $this->client->expects('listObjectsV2')->andReturn(($this->page)(['a' => 1]));
    $this->coordinator->discover('documents', $this->runRecord->uuid);
    $this->client->expects('listObjectsV2')->andThrow(new RuntimeException('interrupted'));
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect($this->runRecord->refresh()->cursor)->toBe('a')
        ->and($this->runRecord->discovery_complete)->toBeFalse()
        ->and(AdoptionItem::sole()->status)->toBe('processing');
});

it('retains the last admitted key across a failed sweep and resumes after byte pressure clears', function (): void {
    $run = $this->runRecord;
    $size = 3 * 1024 ** 3;
    $page = $this->page;
    $requests = [];
    $this->client->expects('listObjectsV2')->times(4)->andReturnUsing(function ($args) use (&$requests, $size, $page) {
        expect(DB::transactionLevel())->toBe(0);
        $requests[] = $args['StartAfter'] ?? null;

        return match (count($requests)) {
            1 => $page(['.resilient-storage/probe' => 1, 'a' => $size, 'b' => $size]),
            2 => throw new RuntimeException('provider unavailable'),
            3 => $page(['b' => $size]),
            4 => $page([]),
        };
    });
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect($run->refresh()->cursor)->toBe('a')->and($run->discovered_bytes)->toBe($size)
        ->and(AdoptionItem::sole()->path)->toBe('a');
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect($run->refresh()->cursor)->toBe('a')->and($run->discovery_complete)->toBeFalse();
    AdoptionItem::sole()->delete();
    $run->update(['completed_count' => 1, 'completed_bytes' => $size]);
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    $this->artisan('resilient-storage:sweep')->assertSuccessful();
    expect($requests)->toBe([null, 'files/a', 'files/a', 'files/b'])
        ->and($run->refresh()->discovery_complete)->toBeTrue()
        ->and($run->discovered_count)->toBe(2)->and($run->discovered_bytes)->toBe(2 * $size)
        ->and(AdoptionItem::sole()->path)->toBe('b')
        ->and($this->state->refresh()->fallback_ready)->toBeFalse();
});

it('discards in-flight pages after pause and resume and waits for both providers', function (): void {
    $uuid = $this->runRecord->uuid;
    $this->client->expects('listObjectsV2')->twice()->andReturnUsing(function () use ($uuid) {
        $this->coordinator->setPaused('documents', $uuid, true);
        app(AdoptionCoordinator::class)->setPaused('documents', $uuid, false);

        return ($this->page)(['stale' => 3]);
    }, fn () => ($this->page)(['fresh' => 4]));
    $this->coordinator->discover('documents', $uuid);
    $this->state->update(['fallback_suspended' => true]);
    $this->coordinator->discover('documents', $uuid);
    expect(AdoptionItem::count())->toBe(0)->and($this->runRecord->refresh()->cursor)->toBeNull();
    $this->state->update(['fallback_suspended' => false]);
    app(AdoptionCoordinator::class)->discover('documents', $uuid);
    expect(AdoptionItem::sole()->path)->toBe('fresh');
});

it('fences mapping drift but permits credential rotation', function (): void {
    $uuid = $this->runRecord->uuid;
    config()->set('filesystems.disks.second.root', 'changed');
    expect(fn () => $this->coordinator->discover('documents', $uuid))->toThrow(RuntimeException::class, 'mapping changed');
    config()->set(['filesystems.disks.second.root' => null, 'filesystems.disks.first.key' => 'test', 'filesystems.disks.first.secret' => 'rotated']);
    $this->client->expects('listObjectsV2')->andReturn(($this->page)([]));
    $this->coordinator->discover('documents', $uuid);
    expect($this->runRecord->refresh()->discovery_complete)->toBeTrue();
});

it('stops issuing listings at the pending count limit even for empty objects', function (): void {
    $this->client->expects('listObjectsV2')->twice()->andReturn(
        ($this->page)(array_fill(1000, 500, 0)), ($this->page)(array_fill(1500, 500, 0)),
    );
    for ($i = 0; $i < 3; $i++) {
        $this->coordinator->discover('documents', $this->runRecord->uuid);
    }
    expect(AdoptionItem::count())->toBe(1000)->and($this->runRecord->refresh()->cursor)->toBe('1999');
});

it('blocks impossible items without advancing past them', function (): void {
    $this->client->expects('listObjectsV2')->andReturn(($this->page)(['a' => 1, 'b' => 6 * 1024 ** 3, 'c' => 1]));
    $this->coordinator->discover('documents', $this->runRecord->uuid);
    expect($this->runRecord->refresh()->status)->toBe('blocked')
        ->and($this->runRecord->cursor)->toBe('a')->and(AdoptionItem::sole()->path)->toBe('a')
        ->and($this->state->refresh()->isAdopting())->toBeTrue();
});

it('bounds concurrent work and replaces expired delivery tokens only while running', function (): void {
    $uuid = $this->runRecord->uuid;
    $this->client->expects('listObjectsV2')->andReturn(($this->page)(array_fill(1, 6, 2)));
    $this->coordinator->discover('documents', $uuid);
    $first = $this->coordinator->claim('documents', $uuid);
    $first->update(['status' => 'replicating']);
    $lost = $this->coordinator->claim('documents', $uuid);
    expect($this->coordinator->claim('documents', $uuid)->path)->toBe('3')
        ->and($this->coordinator->claim('documents', $uuid)->path)->toBe('4')
        ->and($this->coordinator->claim('documents', $uuid))->toBeNull();
    $this->coordinator->setPaused('documents', $uuid, true);
    $this->travel(400)->seconds();
    expect($this->coordinator->claim('documents', $uuid))->toBeNull();
    $this->coordinator->setPaused('documents', $uuid, false);
    $next = app(AdoptionCoordinator::class)->claim('documents', $uuid);
    expect($next->id)->toBe($lost->id)->and($next->lease_token)->not->toBe($lost->lease_token);
});

it('rolls back the entire page when interrupted between insertion and checkpointing', function (): void {
    $uuid = $this->runRecord->uuid;
    $this->client->expects('listObjectsV2')->twice()->andReturn(($this->page)(['a' => 1, 'b' => 2]));
    $interrupt = true;
    Adoption::saving(function () use (&$interrupt) {
        if ($interrupt) {
            $interrupt = false;
            throw new RuntimeException('interrupted');
        }
    });
    expect(fn () => $this->coordinator->discover('documents', $uuid))->toThrow(RuntimeException::class, 'interrupted')
        ->and(AdoptionItem::count())->toBe(0)->and($this->runRecord->refresh()->cursor)->toBeNull();
    $this->coordinator->discover('documents', $uuid);
    expect(AdoptionItem::count())->toBe(2)->and($this->runRecord->refresh()->discovered_bytes)->toBe(3);
});
