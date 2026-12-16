<?php

use Ephort\ResilientStorage\Adoption\AdoptionCoordinator;
use Ephort\ResilientStorage\Adoption\AdoptionLayout;
use Ephort\ResilientStorage\Adoption\AdoptionPreflight;
use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Filesystem\FilesystemManager;
use Illuminate\Support\Facades\Queue;

beforeEach(function (): void {
    config()->set([
        'database.default' => 'sqlite',
        'database.connections.sqlite.database' => ':memory:',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.adoption.backends' => ['first' => 'conditional-metadata', 'second' => 'create-only'],
        'filesystems.disks' => [
            'documents' => ['driver' => 'resilient', 'preferred' => 'first', 'fallback' => 'second'],
            'first' => ['driver' => 's3', 'bucket' => 'originals', 'root' => 'files'],
            'second' => ['driver' => 's3', 'bucket' => 'replicas'],
        ],
    ]);
    $this->migratePackageDatabase();
    $this->artisan('resilient-storage:initialize')->assertSuccessful();
    Queue::fake();
    $this->mock(FilesystemManager::class)->shouldNotReceive('build');
    $this->preflight = $this->mock(AdoptionPreflight::class);
    $this->preflight->allows('check')->with(Mockery::type(AdoptionLayout::class))->byDefault();
    $this->state = FailoverState::sole();
    $this->state->update(['fallback_ready' => true, 'last_verified_at' => now(), 'last_verified_epoch' => $this->state->epoch]);
    $this->state->refresh();
    $this->assertUnstarted = function (): void {
        expect(Adoption::count())->toBe(0)
            ->and(FailoverState::sole()->getAttributes())->toBe($this->state->getAttributes());
        Queue::assertNothingPushed();
    };
});

it('takes ownership and invalidates verification after confirmation', function (): void {
    $this->preflight->expects('check')->with(Mockery::on(
        fn (AdoptionLayout $layout) => $layout->mapping->logicalDisk === 'documents' && $layout->writesEnabled
    ));
    $this->artisan('resilient-storage:adopt documents')
        ->expectsConfirmation('Proceed with adoption?', 'yes')->assertSuccessful();

    $run = Adoption::sole();
    expect($run->status)->toBe('running')->and($run->logical_disk)->toBe('documents')
        ->and($run->epoch)->toBe($this->state->epoch + 1)
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid)
        ->and($this->state->epoch)->toBe($run->epoch)
        ->and($this->state->fallback_ready)->toBeFalse()
        ->and($this->state->last_verified_at)->toBeNull()
        ->and($this->state->last_verified_epoch)->toBeNull();
    Queue::assertNothingPushed();
});

it('leaves the disk untouched when adoption is declined', function (): void {
    $this->artisan('resilient-storage:adopt documents')
        ->expectsConfirmation('Proceed with adoption?', 'no')->assertExitCode(1);
    ($this->assertUnstarted)();
});

it('requires explicit consent for unattended adoption', function (): void {
    $this->artisan('resilient-storage:adopt documents --no-interaction')->assertExitCode(1);
    ($this->assertUnstarted)();
});

it('rejects incompatible adoption options', function (string $options): void {
    $this->artisan("resilient-storage:adopt documents $options")->assertExitCode(2);
    ($this->assertUnstarted)();
})->with([
    '--verify-content', '--dry-run --yes', '--dry-run --pause', '--dry-run --resume',
    '--dry-run --retry-failed', '--pause --yes', '--pause --resume', '--pause --retry-failed',
    '--resume --retry-failed',
]);

it('requires both write policies even with consent', function (string $backend): void {
    config()->set("resilient-storage.adoption.backends.$backend", null);
    $this->artisan('resilient-storage:adopt documents --yes')->assertExitCode(2);
    ($this->assertUnstarted)();
})->with(['first', 'second']);

it('leaves ownership untouched when preflight fails', function (): void {
    $this->preflight->expects('check')->andThrow(new RuntimeException('preflight failed'));
    $this->artisan('resilient-storage:adopt documents --yes')->assertExitCode(1);
    ($this->assertUnstarted)();
});

it('rejects a second start without replacing the active run', function (): void {
    $this->artisan('resilient-storage:adopt documents --yes --no-interaction')->assertSuccessful();
    $run = Adoption::sole();
    $this->artisan('resilient-storage:adopt documents --yes')->assertExitCode(1);

    expect(Adoption::sole()->getAttributes())->toBe($run->getAttributes())
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid)
        ->and($this->state->epoch)->toBe($run->epoch);
});

it('pauses immediately and resumes the same run only with consent', function (): void {
    $this->artisan('resilient-storage:adopt documents --yes')->assertSuccessful();
    $run = Adoption::sole();
    $this->artisan('resilient-storage:adopt documents --pause')->assertSuccessful();
    expect($run->refresh()->status)->toBe('paused')
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid);

    $this->artisan('resilient-storage:adopt documents --resume --no-interaction')->assertExitCode(1);
    expect($run->refresh()->status)->toBe('paused');
    $this->artisan('resilient-storage:adopt documents --resume --yes')->assertSuccessful();
    expect($run->refresh()->status)->toBe('running')
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid)
        ->and($this->state->epoch)->toBe($run->epoch);
});

it('requeues failed inspections only after retry consent', function (): void {
    $this->artisan('resilient-storage:adopt documents --yes')->assertSuccessful();
    $run = Adoption::sole();
    $run->update([
        'status' => 'blocked', 'blocked_reason' => 'inspection_failed',
        'cursor' => 'doc', 'discovered_count' => 1, 'discovered_bytes' => 3,
    ]);
    $item = new AdoptionItem;
    $item->forceFill([
        'adoption_uuid' => $run->uuid, 'path' => 'doc', 'path_hash' => hash('sha256', 'doc'),
        'size' => 3, 'etag' => '"src"', 'status' => 'failed',
    ])->save();

    $this->artisan('resilient-storage:adopt documents --retry-failed --no-interaction')->assertExitCode(1);
    expect($run->refresh()->status)->toBe('blocked')->and($item->refresh()->status)->toBe('failed');
    $this->artisan('resilient-storage:adopt documents --retry-failed --yes')->assertSuccessful();
    expect($run->refresh()->status)->toBe('running')->and($run->blocked_reason)->toBeNull()
        ->and($run->cursor)->toBe('doc')->and($item->refresh()->status)->toBe('pending')
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid);
});

it('cannot undo a newer pause while the operator is confirming resume', function (): void {
    $this->artisan('resilient-storage:adopt documents --yes')->assertSuccessful();
    $this->artisan('resilient-storage:adopt documents --pause')->assertSuccessful();
    $this->preflight->expects('check')->andReturnUsing(function (): void {
        $run = Adoption::sole();
        $coordinator = app(AdoptionCoordinator::class);
        $coordinator->setPaused('documents', $run->uuid, false);
        $coordinator->setPaused('documents', $run->uuid, true);
    });
    $this->artisan('resilient-storage:adopt documents --resume --yes')->assertFailed();
    expect(Adoption::sole()->status)->toBe('paused');
});

it('keeps the run paused when the fallback root drifts', function (): void {
    $this->artisan('resilient-storage:adopt documents --yes')->assertSuccessful();
    $this->artisan('resilient-storage:adopt documents --pause')->assertSuccessful();
    $run = Adoption::sole();
    config()->set('filesystems.disks.second.root', 'changed');

    $this->artisan('resilient-storage:adopt documents --resume --yes')->assertExitCode(1);
    expect(Adoption::sole()->getAttributes())->toBe($run->getAttributes())
        ->and($this->state->refresh()->adoption_uuid)->toBe($run->uuid)
        ->and($this->state->epoch)->toBe($run->epoch);
    Queue::assertNothingPushed();
});
