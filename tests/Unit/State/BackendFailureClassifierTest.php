<?php

use Ephort\ResilientStorage\Enums\BackendFailureType;
use Ephort\ResilientStorage\Enums\BackendOperation;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use League\Flysystem\UnableToReadFile;

it('uses the highest-priority classification from a nested exception chain', function (): void {
    // Arrange
    $authenticationFailure = new class('forbidden') extends Exception
    {
        public function getStatusCode(): int
        {
            return 403;
        }
    };
    $wrappedFailure = new Exception('connection refused', 0, $authenticationFailure);

    // Act
    $classification = (new BackendFailureClassifier)->classify($wrappedFailure, BackendOperation::Read);

    // Assert
    expect($classification->type)->toBe(BackendFailureType::Authentication)
        ->and($classification->retryable)->toBeFalse()
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBeTrue()
        ->and($classification->statusCode)->toBe(403);
});

it('classifies a 404 according to whether the operation looks up an object', function (BackendOperation $operation, BackendFailureType $expected): void {
    // Arrange
    $failure = new Exception('not found', 404);

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, $operation);

    // Assert
    expect($classification->type)->toBe($expected)
        ->and($classification->retryable)->toBeFalse()
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBe($expected === BackendFailureType::Configuration)
        ->and($classification->statusCode)->toBe(404);
})->with([
    'read' => [BackendOperation::Read, BackendFailureType::MissingObject],
    'delete' => [BackendOperation::Delete, BackendFailureType::MissingObject],
    'metadata' => [BackendOperation::Metadata, BackendFailureType::MissingObject],
    'write' => [BackendOperation::Write, BackendFailureType::Configuration],
    'copy' => [BackendOperation::Copy, BackendFailureType::Configuration],
    'list' => [BackendOperation::List, BackendFailureType::Configuration],
    'health probe' => [BackendOperation::HealthProbe, BackendFailureType::Configuration],
]);

it('classifies a flysystem missing-file exception without a provider status', function (): void {
    // Arrange
    $failure = UnableToReadFile::fromLocation('missing.txt', 'file does not exist');

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Read);

    // Assert
    expect($classification->type)->toBe(BackendFailureType::MissingObject)
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBeFalse();
});

it('classifies transport errors as availability failures', function (string $message): void {
    // Arrange
    $failure = new Exception($message);

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Write);

    // Assert
    expect($classification->type)->toBe(BackendFailureType::Unavailable)
        ->and($classification->retryable)->toBeTrue()
        ->and($classification->mayFailOver)->toBeTrue()
        ->and($classification->critical)->toBeFalse();
})->with([
    'connection refused' => 'Connection refused by upstream',
    'connection reset' => 'Connection reset by peer',
    'unreachable network' => 'Network is unreachable',
    'DNS resolution' => 'Could not resolve host: storage.example.test',
    'getaddrinfo' => 'getaddrinfo failed',
    'operation timeout' => 'Operation timed out after 30 seconds',
    'connection timeout' => 'Connection timed out',
    'TLS handshake' => 'TLS handshake failed',
    'TLS certificate' => 'SSL certificate problem',
    'cURL transport code' => 'cURL error 28: request timeout',
]);

it('classifies a provider 5xx response as an availability failure', function (): void {
    // Arrange
    $failure = new class('service unavailable') extends Exception
    {
        public function getResponse(): object
        {
            return new class
            {
                public function getStatusCode(): int
                {
                    return 503;
                }
            };
        }
    };

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Write);

    // Assert
    expect($classification->type)->toBe(BackendFailureType::Unavailable)
        ->and($classification->retryable)->toBeTrue()
        ->and($classification->mayFailOver)->toBeTrue()
        ->and($classification->critical)->toBeFalse()
        ->and($classification->statusCode)->toBe(503);
});

it('fails closed for authentication configuration and capacity failures', function (string $providerCode, BackendFailureType $expected): void {
    // Arrange
    $failure = new class($providerCode) extends Exception
    {
        public function __construct(private readonly string $providerCode)
        {
            parent::__construct('provider failure');
        }

        public function getAwsErrorCode(): string
        {
            return $this->providerCode;
        }
    };

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Write);

    // Assert
    expect($classification->type)->toBe($expected)
        ->and($classification->retryable)->toBeFalse()
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBeTrue()
        ->and($classification->providerCode)->toBe($providerCode);
})->with([
    'authentication' => ['SignatureDoesNotMatch', BackendFailureType::Authentication],
    'configuration' => ['NoSuchBucket', BackendFailureType::Configuration],
    'capacity' => ['StorageFull', BackendFailureType::Capacity],
]);

it('classifies authentication and capacity HTTP statuses as fail-closed', function (int $status, BackendFailureType $expected): void {
    // Arrange
    $failure = new Exception('HTTP failure', $status);

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Write);

    // Assert
    expect($classification->type)->toBe($expected)
        ->and($classification->retryable)->toBeFalse()
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBeTrue()
        ->and($classification->statusCode)->toBe($status);
})->with([
    'unauthorized' => [401, BackendFailureType::Authentication],
    'forbidden' => [403, BackendFailureType::Authentication],
    'insufficient storage' => [507, BackendFailureType::Capacity],
]);

it('permits throttling failover only at the configured consecutive failure threshold', function (int $consecutiveThrottles, bool $mayFailOver): void {
    // Arrange
    config()->set('resilient-storage.health.throttle_failure_threshold', 3);
    $failure = new Exception('too many requests', 429);

    // Act
    $classification = (new BackendFailureClassifier)->classify(
        failure: $failure,
        operation: BackendOperation::Write,
        consecutiveThrottles: $consecutiveThrottles,
    );

    // Assert
    expect($classification->type)->toBe(BackendFailureType::Throttled)
        ->and($classification->retryable)->toBeTrue()
        ->and($classification->mayFailOver)->toBe($mayFailOver)
        ->and($classification->critical)->toBeFalse();
})->with([
    'below threshold' => [2, false],
    'at threshold' => [3, true],
    'above threshold' => [4, true],
]);

it('fails closed when a failure cannot be classified', function (): void {
    // Arrange
    $failure = new Exception('an unexpected backend failure');

    // Act
    $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::Read);

    // Assert
    expect($classification->type)->toBe(BackendFailureType::Unknown)
        ->and($classification->retryable)->toBeFalse()
        ->and($classification->mayFailOver)->toBeFalse()
        ->and($classification->critical)->toBeTrue()
        ->and($classification->statusCode)->toBeNull()
        ->and($classification->providerCode)->toBeNull();
});
