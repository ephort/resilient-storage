# Extension Contracts and Events

The supported extension contracts are:

- `ReplicationExecutor` with `ReplicationResult`, `ReplicationIdentity`, `ReplicationScope`, and `ObjectIdentityResult`.
- `StorageHealthProbe` with `HealthProbeResult`.
- `BackendRole` when consuming package events.

Set `resilient-storage.executor` or `resilient-storage.health.probe` to a container-resolvable implementation class. Implementations must enforce the documented timeout, identity, metadata, visibility, and reserved-prefix behavior. Other concrete package services, jobs, models, and state classes are implementation details.

## Events

The package dispatches these stable events at storage lifecycle boundaries:

- `StorageFailedOver`
- `StorageRecoveryStarted`
- `StorageVerificationFailed`
- `StorageRecovered`
- `StorageReplicationPermanentlyFailed`
- `StorageAuthenticationFailed`

Each event exposes `logicalDisk`, typed `backendRole`, durable `epoch`, nullable or concrete `operationUuid`, and scalar `context`. Permanent replication events also expose `generation`. Context is bounded and sanitized; it never contains object bytes or provider credentials.

Failover, recovery, and permanent-replication events are dispatched only after their durable state transition is applied. `StorageVerificationFailed` can also report a manual or prefix-scoped diagnostic failure that does not mutate durable state.

`StorageMaintenanceFailed` reports queue delivery failures and permanent capability probe failures. Its payload is operational and is not part of the stable extension contract. `StorageReplicationPermanentlyFailed` means the current object actually failed permanently or exhausted its chargeable budget.

### Provider-aware results

A retryable failure without availability evidence counts against the object's retry budget. For a confirmed transport outage return `ReplicationResult::failure('Provider unavailable.', retryable: true, unavailable: true, unavailableBackend: $physicalDisk)`. Leave the backend null only when the outage is confirmed but either end of a copy could be responsible. `affectedBackend` identifies a known endpoint for other causes such as `ProviderFailure::Throttled`. Return a non-retryable result for authentication, permissions, capacity, configuration or integrity errors.

`ObjectIdentityResult::failure()` and `HealthProbeResult::unhealthy()` also accept `unavailable` and `cause`. Never report an inspection failure as absence. A healthy probe must exercise the configured storage capabilities, including metadata, visibility and verified deletion where applicable. Keep messages free of credentials, URLs and object contents.
