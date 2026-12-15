<?php

namespace Ephort\ResilientStorage\State;

use Ephort\ResilientStorage\Enums\BackendFailureType;
use Ephort\ResilientStorage\Enums\BackendOperation;
use Ephort\ResilientStorage\Support\BackendFailure;
use League\Flysystem\FilesystemOperationFailed;
use ReflectionMethod;
use Throwable;

final class BackendFailureClassifier
{
    private const array AUTHENTICATION_CODES = [
        'accessdenied',
        'expiredtoken',
        'invalidaccesskeyid',
        'invalidsignature',
        'signaturedoesnotmatch',
    ];

    private const array CAPACITY_CODES = [
        'insufficientstorage',
        'quotaexceeded',
        'storagefull',
    ];

    private const array CONFIGURATION_CODES = [
        'invalidregion',
        'nosuchbucket',
        'permanentredirect',
    ];

    private const array MISSING_OBJECT_CODES = [
        'nosuchkey',
        'notfound',
    ];

    private const array THROTTLING_CODES = [
        'requestlimitexceeded',
        'slowdown',
        'throttling',
        'throttlingexception',
        'toomanyrequests',
    ];

    public static function isThrottleCode(string $code): bool
    {
        return in_array(strtolower($code), self::THROTTLING_CODES, true);
    }

    public function classify(
        Throwable $failure,
        BackendOperation $operation,
        int $consecutiveThrottles = 1,
    ): BackendFailure {
        $classifications = [];

        foreach ($this->chain($failure) as $cause) {
            $status = $this->statusCode($cause);
            $providerCode = $this->providerCode($cause);
            $normalizedCode = strtolower($providerCode ?? '');

            if (in_array($normalizedCode, self::AUTHENTICATION_CODES, true) || in_array($status, [401, 403], true)) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Authentication,
                    retryable: false,
                    mayFailOver: false,
                    critical: true,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if (in_array($normalizedCode, self::CONFIGURATION_CODES, true)) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Configuration,
                    retryable: false,
                    mayFailOver: false,
                    critical: true,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if (in_array($normalizedCode, self::CAPACITY_CODES, true) || $status === 507) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Capacity,
                    retryable: false,
                    mayFailOver: false,
                    critical: true,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if (self::isThrottleCode($normalizedCode) || $status === 429) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Throttled,
                    retryable: true,
                    mayFailOver: $consecutiveThrottles >= $this->throttleThreshold(),
                    critical: false,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if ($operation->isObjectLookup() && ($status === 404 || in_array($normalizedCode, self::MISSING_OBJECT_CODES, true))) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::MissingObject,
                    retryable: false,
                    mayFailOver: false,
                    critical: false,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if ($status === 404) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Configuration,
                    retryable: false,
                    mayFailOver: false,
                    critical: true,
                    statusCode: $status,
                    providerCode: $providerCode,
                );

                continue;
            }

            if (($status !== null && $status >= 500) || $this->isNetworkFailure($cause)) {
                $classifications[] = new BackendFailure(
                    type: BackendFailureType::Unavailable,
                    retryable: true,
                    mayFailOver: true,
                    critical: false,
                    statusCode: $status,
                    providerCode: $providerCode,
                );
            }
        }

        foreach ([
            BackendFailureType::Authentication,
            BackendFailureType::Configuration,
            BackendFailureType::Capacity,
            BackendFailureType::MissingObject,
            BackendFailureType::Throttled,
            BackendFailureType::Unavailable,
        ] as $type) {
            foreach ($classifications as $classification) {
                if ($classification->type === $type) {
                    return $classification;
                }
            }
        }

        // A standalone adapter reason is a fallback only. Never let a wrapper
        // override a classified response or establish absence from its location.
        if ($operation->isObjectLookup() && $this->isMissingObjectFailure($failure)) {
            return new BackendFailure(
                type: BackendFailureType::MissingObject,
                retryable: false,
                mayFailOver: false,
                critical: false,
            );
        }

        return new BackendFailure(
            type: BackendFailureType::Unknown,
            retryable: false,
            mayFailOver: false,
            critical: true,
        );
    }

    /** @return list<Throwable> */
    private function chain(Throwable $failure): array
    {
        $chain = [];

        do {
            $chain[] = $failure;
            $failure = $failure->getPrevious();
        } while ($failure instanceof Throwable);

        return $chain;
    }

    private function statusCode(Throwable $failure): ?int
    {
        if (method_exists($failure, 'getStatusCode')) {
            $status = $this->invoke($failure, 'getStatusCode');

            return is_int($status) ? $status : null;
        }

        if (method_exists($failure, 'getResponse')) {
            $response = $this->invoke($failure, 'getResponse');

            if (is_object($response) && method_exists($response, 'getStatusCode')) {
                $status = $this->invoke($response, 'getStatusCode');

                return is_int($status) ? $status : null;
            }
        }

        $code = $failure->getCode();

        return is_int($code) && $code >= 100 && $code <= 599 ? $code : null;
    }

    private function providerCode(Throwable $failure): ?string
    {
        foreach (['getAwsErrorCode', 'getErrorCode'] as $method) {
            if (method_exists($failure, $method)) {
                $code = $this->invoke($failure, $method);

                if (is_string($code) && $code !== '') {
                    return $code;
                }
            }
        }

        return null;
    }

    private function invoke(object $object, string $method): mixed
    {
        $reflection = new ReflectionMethod($object, $method);

        return $reflection->isPublic() ? $reflection->invoke($object) : null;
    }

    private function isNetworkFailure(Throwable $failure): bool
    {
        if (is_a($failure, 'Psr\Http\Client\NetworkExceptionInterface')) {
            return true;
        }

        $class = strtolower($failure::class);
        $message = $this->diagnostic($failure);

        return str_contains($class, 'connectexception')
            || str_contains($class, 'timeoutexception')
            || str_contains($message, 'connection refused')
            || str_contains($message, 'connection reset')
            || str_contains($message, 'network is unreachable')
            || str_contains($message, 'could not resolve host')
            || str_contains($message, 'getaddrinfo failed')
            || str_contains($message, 'operation timed out')
            || str_contains($message, 'connection timed out')
            || str_contains($message, 'tls handshake')
            || str_contains($message, 'ssl_connect')
            || str_contains($message, 'ssl certificate')
            || preg_match('/curl error (6|7|28|35|51|60)\b/', $message) === 1;
    }

    private function isMissingObjectFailure(Throwable $failure): bool
    {
        return $failure->getPrevious() === null && in_array($this->diagnostic($failure), [
            'file does not exist', 'object does not exist', 'does not exist', 'no such key', 'object not found',
        ], true);
    }

    private function diagnostic(Throwable $failure): string
    {
        if (! $failure instanceof FilesystemOperationFailed) {
            return strtolower(trim($failure->getMessage()));
        }

        $reason = method_exists($failure, 'reason') ? $this->invoke($failure, 'reason') : null;

        return is_string($reason) ? strtolower(trim($reason)) : '';
    }

    private function throttleThreshold(): int
    {
        return max(1, (int) config('resilient-storage.health.throttle_failure_threshold', 3));
    }
}
