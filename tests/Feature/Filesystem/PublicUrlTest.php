<?php

use Ephort\ResilientStorage\Contracts\ReplicationExecutor;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\Tests\Fixtures\FakeReplicationExecutor;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Storage;

beforeEach(function (): void {
    config()->set([
        'cache.default' => 'array',
        'resilient-storage.locks.store' => 'array',
        'resilient-storage.executor' => FakeReplicationExecutor::class,
        'filesystems.disks.documents-primary' => [
            'driver' => 'local',
            'root' => storage_path('framework/testing/disks/documents-primary'),
            'throw' => true,
        ],
        'filesystems.disks.documents-fallback' => [
            'driver' => 'local',
            'root' => storage_path('framework/testing/disks/documents-fallback'),
            'throw' => true,
        ],
    ]);

    $this->migratePackageDatabase();

    Storage::forgetDisk(['documents', 'documents-primary', 'documents-fallback']);
});

it('resolves the Laravel driver and emits only its stable configured URL', function (): void {
    // Arrange
    if (DB::connection()->getDriverName() !== 'mysql') {
        $this->markTestSkipped('MySQL is required to resolve the resilient driver.');
    }

    config()->set('filesystems.disks.documents', [
        'name' => 'documents',
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
        'url' => 'https://assets.example.test/media',
    ]);

    // Act
    $disk = Storage::disk('documents');

    if (! $disk instanceof FilesystemAdapter) {
        throw new RuntimeException('The resilient driver did not return Laravel filesystem adapter.');
    }

    $url = $disk->url('/reports/annual.pdf');
    $written = $disk->put('reports/annual.pdf', 'annual report');

    // Assert
    expect($disk)->toBeInstanceOf(FilesystemAdapter::class)
        ->and($url)->toBe('https://assets.example.test/media/reports/annual.pdf')
        ->and($written)->toBeTrue()
        ->and($disk->get('reports/annual.pdf'))->toBe('annual report')
        ->and(Storage::disk('documents-primary')->get('reports/annual.pdf'))->toBe('annual report')
        ->and(Storage::disk('documents-fallback')->get('reports/annual.pdf'))->toBe('annual report');
});

it('does not derive a public URL from either physical backend', function (): void {
    // Arrange
    if (DB::connection()->getDriverName() !== 'mysql') {
        $this->markTestSkipped('MySQL is required to resolve the resilient driver.');
    }

    config()->set('filesystems.disks.documents', [
        'name' => 'documents',
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
    ]);

    // Act
    $url = function (): string {
        $disk = Storage::disk('documents');

        if (! $disk instanceof FilesystemAdapter) {
            throw new RuntimeException('The resilient driver did not return Laravel filesystem adapter.');
        }

        return $disk->url('private.pdf');
    };

    // Assert
    expect($url)->toThrow(RuntimeException::class, 'does not have a public URL configured');
});

it('rejects an ambiguous logical disk configuration without an explicit name', function (): void {
    // Arrange
    config()->set('filesystems.disks.documents', [
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'requires its logical disk name');
});

it('rejects a logical identity that differs from the configuration being resolved', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'name' => 'other-documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'filesystems.disks.other-documents' => [
            'name' => 'other-documents',
            'driver' => 'resilient',
            'preferred' => 'other-primary',
            'fallback' => 'other-fallback',
        ],
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'does not match its named configuration');
});

it('rejects physical disks that swallow backend exceptions', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents.name' => 'documents',
        'filesystems.disks.documents.driver' => 'resilient',
        'filesystems.disks.documents.preferred' => 'documents-primary',
        'filesystems.disks.documents.fallback' => 'documents-fallback',
        'filesystems.disks.documents-primary.throw' => false,
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'must set [throw] to true');
});

it('rejects invalid package connection deadlines before building an S3 adapter', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents.name' => 'documents',
        'filesystems.disks.documents.driver' => 'resilient',
        'filesystems.disks.documents.preferred' => 'documents-primary',
        'filesystems.disks.documents.fallback' => 'documents-fallback',
        'filesystems.disks.documents-primary.driver' => 's3',
        'filesystems.disks.documents-primary.throw' => true,
        'resilient-storage.timeouts.connection' => 0,
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'timeouts must be positive integers');
});

it('rejects ACL-managed S3 backends without explicit object ACL support', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'filesystems.disks.documents-primary' => [
            'driver' => 's3',
            'throw' => true,
            'retries' => 0,
            'http' => ['timeout' => 1, 'connect_timeout' => 1],
        ],
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => false,
        ],
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(
        InvalidStorageConfigurationException::class,
        'ACL-managed visibility requires explicit object ACL support',
    );
});

it('rejects incompatible bucket policies across physical backends', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'filesystems.disks.documents-primary' => [
            'driver' => 's3',
            'throw' => true,
            'retries' => 0,
            'http' => ['timeout' => 1, 'connect_timeout' => 1],
        ],
        'filesystems.disks.documents-fallback' => [
            'driver' => 's3',
            'throw' => true,
            'retries' => 0,
            'http' => ['timeout' => 1, 'connect_timeout' => 1],
        ],
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'public',
        ],
        'resilient-storage.visibility.backends.documents-fallback' => [
            'strategy' => 'bucket-policy-managed',
            'object_acl_supported' => false,
            'visibility' => 'private',
        ],
    ]);

    // Act / Assert
    expect(fn () => Storage::disk('documents'))->toThrow(
        InvalidStorageConfigurationException::class,
        'incompatible bucket-policy visibility',
    );
});

it('rejects malformed HTTP options before building an S3 adapter', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'filesystems.disks.documents-primary' => [
            'driver' => 's3',
            'throw' => true,
            'retries' => 1,
            'http' => 'invalid-http-configuration',
        ],
        'resilient-storage.visibility.backends.documents-primary' => [
            'strategy' => 'acl-managed',
            'object_acl_supported' => true,
        ],
    ]);

    // Act / Assert
    expect(fn () => Storage::disk('documents'))->toThrow(
        InvalidStorageConfigurationException::class,
        'HTTP settings and filesystem options must be arrays',
    );
});

it('requires the operation timeout to cover an authoritative retry', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.standby.timeout' => 10,
        'resilient-storage.timeouts.operation' => 15,
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    ]);

    // Act / Assert
    expect(fn () => Storage::disk('documents'))->toThrow(
        InvalidStorageConfigurationException::class,
        'Storage deadlines must be positive',
    );
});

it('requires custom network adapters to configure their enforced timeout', function (): void {
    // Arrange
    config()->set([
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
        'filesystems.disks.documents-primary' => [
            'driver' => 'custom-network',
            'throw' => true,
            'resilient_timeout_enforced' => true,
            'resilient_timeout_seconds' => 6,
        ],
    ]);

    // Act / Assert
    expect(fn () => Storage::disk('documents'))->toThrow(
        InvalidStorageConfigurationException::class,
        'must declare and configure an enforced whole-operation timeout',
    );
});

it('requires a custom executor for non-S3 physical backends', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.executor' => null,
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    ]);

    // Act / Assert
    expect(fn () => Storage::disk('documents'))->toThrow(
        InvalidStorageConfigurationException::class,
        'requires a custom replication executor',
    );
});

it('recognizes a container-bound custom executor for non-S3 physical backends', function (): void {
    // Arrange
    config()->set([
        'resilient-storage.executor' => null,
        'filesystems.disks.documents' => [
            'name' => 'documents',
            'driver' => 'resilient',
            'preferred' => 'documents-primary',
            'fallback' => 'documents-fallback',
        ],
    ]);
    app()->instance(ReplicationExecutor::class, new FakeReplicationExecutor);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    if (DB::connection()->getDriverName() === 'mysql') {
        expect($resolve())->toBeInstanceOf(FilesystemAdapter::class);

        return;
    }

    expect($resolve)->toThrow(
        InvalidStorageConfigurationException::class,
        'requires a MySQL database connection',
    );
});

it('rejects databases without the required MySQL locking semantics', function (): void {
    // Arrange
    if (DB::connection()->getDriverName() === 'mysql') {
        $this->markTestSkipped('The configured database already provides MySQL locking semantics.');
    }

    config()->set('filesystems.disks.documents', [
        'name' => 'documents',
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'requires a MySQL database connection');
});

it('rejects unsafe public URL configuration before resolving physical disks', function (string $url): void {
    // Arrange
    config()->set('filesystems.disks.documents', [
        'name' => 'documents',
        'driver' => 'resilient',
        'preferred' => 'documents-primary',
        'fallback' => 'documents-fallback',
        'url' => $url,
    ]);

    // Act
    $resolve = fn () => Storage::disk('documents');

    // Assert
    expect($resolve)->toThrow(InvalidStorageConfigurationException::class, 'invalid public URL');
})->with([
    'non-HTTP scheme' => 'ftp://assets.example.test',
    'credentials' => 'https://user:secret@assets.example.test',
    'query string' => 'https://assets.example.test?origin=provider',
    'fragment' => 'https://assets.example.test#media',
]);
