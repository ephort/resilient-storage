<?php

namespace Ephort\ResilientStorage\Adoption;

use Ephort\ResilientStorage\Enums\DesiredObjectState;
use Ephort\ResilientStorage\Enums\ReplicationOperationType;
use Ephort\ResilientStorage\Enums\ReplicationStatus;
use Ephort\ResilientStorage\Models\ObjectState;
use Ephort\ResilientStorage\Models\ReplicationOperation;

/** Comparable attributes; provider ETags are not portable content digests. */
final readonly class ObjectEvidence
{
    /**
     * @param  array<string, string>  $headers
     * @param  array<string, string>  $metadata
     */
    public function __construct(
        public array $headers,
        public array $metadata,
        public ?string $checksum,
    ) {}

    public function matches(self $other): bool
    {
        return $this->headers === $other->headers
            && $this->metadata === $other->metadata
            && $this->checksum === $other->checksum;
    }

    public function hasTransferTimestamps(): bool
    {
        return isset($this->metadata['btime']) || isset($this->metadata['mtime']);
    }

    public function matchesHistory(string $path, ObjectState $state, self $other): bool
    {
        $operation = ReplicationOperation::query()->useWritePdo()->where('logical_disk', $state->logical_disk)
            ->where('operation_type', ReplicationOperationType::Copy)->where('status', ReplicationStatus::Completed)
            ->when($state->getConnection()->transactionLevel() > 0, fn ($query) => $query->lockForUpdate())
            ->find($state->latest_operation_uuid);
        $declared = $operation->object_metadata['metadata'] ?? [];

        return self::ownsPath($state, $operation, $path) && is_array($declared)
            && $this->matchesManagedCopy($other, $state, $declared) && $this->preservesOriginal($operation);
    }

    public function attributesHash(): string
    {
        return hash('sha256', json_encode([$this->headers, $this->metadata], JSON_THROW_ON_ERROR));
    }

    /** The caller selects completed copy operations on this disk only. */
    public static function ownsPath(ObjectState $state, ?ReplicationOperation $operation, string $path): bool
    {
        return $state->path === $path && $state->desired_state === DesiredObjectState::Present
            && $state->generation >= 1 && $operation !== null && $operation->storage_object_state_id === $state->id
            && $operation->uuid === $state->latest_operation_uuid && $operation->path === $path
            && $operation->generation === $state->generation && $operation->checksum === $state->checksum;
    }

    /**
     * rclone can add timestamps to a managed replica. Only disregard those
     * fields when the completed operation did not declare them as user data.
     *
     * @param  array<string, mixed>  $declared
     */
    public function matchesManagedCopy(self $other, ObjectState $state, array $declared): bool
    {
        if (! $this->matchesState($state) || ! $other->matchesState($state)
            || $this->headers !== $other->headers || $this->checksum !== $other->checksum) {
            return false;
        }
        $declared = array_change_key_case($declared);
        $first = $this->metadata;
        $second = $other->metadata;
        foreach ($declared as $key => $value) {
            if (! is_scalar($value) || ($first[$key] ?? null) !== (string) $value) {
                return false;
            }
        }
        foreach (['btime', 'mtime'] as $name) {
            if (! array_key_exists($name, $declared)) {
                unset($first[$name], $second[$name]);
            }
        }

        return $first === $second;
    }

    public function matchesState(ObjectState $state): bool
    {
        return $state->checksum !== null && preg_match('/^[a-f0-9]{64}$/D', $state->checksum) === 1
            && ($this->metadata['resilient-operation-uuid'] ?? null) === $state->latest_operation_uuid
            && ($this->metadata['resilient-generation'] ?? null) === (string) $state->generation
            && ($this->metadata['resilient-checksum'] ?? null) === $state->checksum
            && ($this->metadata['resilient-visibility'] ?? 'private') === 'private'
            && ($this->checksum === null || $this->checksum === $state->checksum);
    }

    /** Equal replicas can still have lost the same original headers or user metadata. */
    public function preservesOriginal(?ReplicationOperation $operation): bool
    {
        $declared = $operation->object_metadata ?? [];
        $type = $declared['content_type'] ?? $declared['mime_type'] ?? null;
        if ($type !== null && (! is_string($type) || ! $this->matchesContentType($type))) {
            return false;
        }
        foreach ($declared['headers'] ?? [] as $name => $value) {
            if (($this->headers[$name] ?? null) !== $value) {
                return false;
            }
        }
        if (! isset($operation->adoption_uuid)) {
            return true;
        }
        $metadata = $this->metadata;
        if (($metadata['resilient-visibility'] ?? null) !== 'private') {
            return false;
        }
        unset($metadata['resilient-operation-uuid'], $metadata['resilient-generation'],
            $metadata['resilient-checksum'], $metadata['resilient-visibility'], $metadata['mtime'], $metadata['btime']);
        $original = new self($this->headers, $metadata, $this->checksum);

        return $original->attributesHash() === ($operation->object_metadata['adopted_attributes_hash'] ?? null);
    }

    private function matchesContentType(string $declared): bool
    {
        // Parameter values such as multipart boundaries can be case-sensitive.
        $expected = explode(';', trim($declared), 2);
        $actual = explode(';', $this->headers['ContentType'] ?? '', 2);

        return strcasecmp($expected[0], $actual[0]) === 0 && ($expected[1] ?? null) === ($actual[1] ?? null);
    }

    public function hasManagedMetadata(): bool
    {
        foreach ($this->metadata as $key => $value) {
            if (str_starts_with($key, 'resilient-')) {
                return true;
            }
        }

        return false;
    }
}
