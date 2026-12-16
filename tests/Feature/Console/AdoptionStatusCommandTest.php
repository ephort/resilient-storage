<?php

use Ephort\ResilientStorage\Models\Adoption;
use Ephort\ResilientStorage\Models\AdoptionItem;
use Ephort\ResilientStorage\Models\FailoverState;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Str;

beforeEach(function (): void {
    $this->migratePackageDatabase();
    $this->state = FailoverState::query()->create([
        'logical_disk' => 'documents',
        'preferred_backend' => 'primary',
        'fallback_backend' => 'secondary',
        'active_backend' => 'primary',
        'epoch' => 3,
    ]);
    $this->adoption = Adoption::query()->create([
        'uuid' => (string) Str::uuid(),
        'logical_disk' => 'documents',
        'epoch' => 3,
        'status' => 'running',
        'fingerprint' => hash('sha256', 'mapping'),
        'cursor' => 'private/cursor',
        'discovered_count' => 8,
        'discovered_bytes' => 800,
        'completed_count' => 3,
        'completed_bytes' => 300,
    ]);
});

it('fails without initializing an unknown disk', function (): void {
    expect(Artisan::call('resilient-storage:adoption-status', ['disk' => 'unknown', '--json' => true]))->toBe(1)
        ->and(json_decode(Artisan::output(), true, flags: JSON_THROW_ON_ERROR)['error'])->toContain('not initialized')
        ->and(FailoverState::query()->count())->toBe(1);
});

it('ignores historical adoptions when no adoption is active', function (): void {
    $this->state->update(['fallback_ready' => true]);

    $this->artisan('resilient-storage:adoption-status documents')
        ->expectsOutputToContain('Fallback ready: yes')
        ->expectsOutputToContain('No active adoption')
        ->doesntExpectOutputToContain('running')
        ->assertSuccessful();
});

it('rejects a pointer to another disk without exposing its identifier', function (): void {
    $this->adoption->update(['logical_disk' => 'other']);
    $this->state->update(['adoption_uuid' => $this->adoption->uuid]);

    $this->artisan('resilient-storage:adoption-status documents')
        ->expectsOutputToContain('Active adoption record missing')
        ->doesntExpectOutputToContain($this->adoption->uuid)
        ->assertFailed();
});

it('reports only active work and recorded health without disclosing private state or writing', function (): void {
    $this->state->update(['adoption_uuid' => $this->adoption->uuid, 'preferred_suspended' => true]);
    $this->adoption->update(['status' => 'blocked', 'blocked_reason' => 'internal-reason']);
    $previous = $this->adoption->replicate();
    $previous->uuid = (string) Str::uuid();
    $previous->save();
    $token = (string) Str::uuid();
    foreach (['pending', 'pending', 'processing', 'replicating', 'failed', 'failed'] as $index => $status) {
        AdoptionItem::query()->create([
            'adoption_uuid' => $index === 5 ? $previous->uuid : $this->adoption->uuid,
            'path' => "private/item-{$index}",
            'path_hash' => hash('sha256', "private/item-{$index}"),
            'size' => 100,
            'etag' => 'private-etag',
            'lease_token' => $token,
            'status' => $status,
        ]);
    }

    $connection = $this->state->getConnection();
    $connection->enableQueryLog();
    foreach ([true, false] as $json) {
        expect(Artisan::call('resilient-storage:adoption-status', ['disk' => 'documents', '--json' => $json]))->toBe(0);
        $output = Artisan::output();
        foreach ([$this->adoption->uuid, $token, 'private', 'internal-reason', 'blocked_reason', '%', 'percent'] as $secret) {
            expect($output)->not->toContain($secret);
        }

        if ($json) {
            $report = json_decode($output, true, flags: JSON_THROW_ON_ERROR);
            expect($report)->toMatchArray([
                'logical_disk' => 'documents',
                'epoch' => 3,
                'status' => 'blocked',
                'discovery_complete' => false,
                'discovered_count' => 8,
                'discovered_bytes' => 800,
                'completed_count' => 3,
                'completed_bytes' => 300,
                'pending' => 2,
                'processing' => 1,
                'replicating' => 1,
                'failed' => 1,
                'preferred_suspended' => true,
                'fallback_suspended' => false,
                'fallback_ready' => false,
            ])->and($report['suggestion'])->toContain('Investigate', 'connectivity');
        } else {
            expect($output)->toContain('Status: blocked', 'Pending: 2', 'Preferred suspended: yes', 'Completed bytes: 300');
        }
    }
    foreach ($connection->getQueryLog() as $query) {
        expect($query['query'])->toMatch('/^select /i');
    }
});

it('shows object progress only once discovery is complete', function (int $total, int $completed, float|int $percent): void {
    $this->state->update(['adoption_uuid' => $this->adoption->uuid]);
    $this->adoption->update([
        'discovery_complete' => true,
        'discovered_count' => $total,
        'completed_count' => $completed,
        'discovered_bytes' => $total * 100,
        'completed_bytes' => $completed * 100,
    ]);

    expect(Artisan::call('resilient-storage:adoption-status', ['disk' => 'documents', '--json' => true]))->toBe(0)
        ->and(json_decode(Artisan::output(), true, flags: JSON_THROW_ON_ERROR))
        ->toMatchArray(['progress_percent' => $percent, 'failed' => 0]);

    $this->artisan('resilient-storage:adoption-status documents')
        ->expectsOutputToContain("{$percent}%")
        ->assertSuccessful();
})->with([[8, 3, 37.5], [0, 0, 100]]);
