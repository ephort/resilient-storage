<?php

use Ephort\ResilientStorage\Adoption\ObjectEvidence;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;
use Illuminate\Support\Str;

it('preserves case-sensitive MIME boundaries while allowing media type case differences', function (): void {
    $operation = new ReplicationOperation(['object_metadata' => ['content_type' => 'multipart/mixed; boundary=AbC']]);
    $copy = fn (string $type) => new ObjectEvidence(['ContentType' => $type], [], hash('sha256', "--AbC--\r\n"));

    expect($copy('MULTIPART/Mixed; boundary=AbC')->preservesOriginal($operation))->toBeTrue()
        ->and($copy('multipart/mixed; boundary=abc')->preservesOriginal($operation))->toBeFalse();
});

it('only ignores transfer timestamps for verified identities without a declared timestamp', function (): void {
    $state = new ObjectState([
        'generation' => 1, 'latest_operation_uuid' => Str::uuid()->toString(), 'checksum' => hash('sha256', 'data'),
    ]);
    $identity = ['resilient-operation-uuid' => $state->latest_operation_uuid, 'resilient-generation' => '1',
        'resilient-checksum' => $state->checksum, 'owner' => 'alice'];
    $copy = fn (array $metadata) => new ObjectEvidence(['CacheControl' => 'private'], $metadata + $identity, $state->checksum);
    $primary = $copy([]);
    $replica = $copy(['btime' => '2026-01-01T00:00:00Z', 'mtime' => '1767225600']);

    expect($primary->matches($replica))->toBeFalse()
        ->and($primary->matchesManagedCopy($replica, $state, []))->toBeTrue()
        ->and($replica->matchesManagedCopy($primary, $state, []))->toBeTrue()
        ->and($primary->matchesManagedCopy($replica, $state, ['Mtime' => 'original']))->toBeFalse()
        ->and($primary->matchesManagedCopy($copy(['owner' => 'bob']), $state, []))->toBeFalse()
        ->and($primary->matchesManagedCopy($copy(['resilient-generation' => '2']), $state, []))->toBeFalse();
});
