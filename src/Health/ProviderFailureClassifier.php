<?php

namespace Ephort\ResilientStorage\Health;

use Ephort\ResilientStorage\Enums\BackendFailureType;
use Ephort\ResilientStorage\Enums\BackendOperation;
use Ephort\ResilientStorage\Enums\ProviderFailure;
use Ephort\ResilientStorage\Exceptions\InvalidRcloneConfigurationException;
use Ephort\ResilientStorage\Exceptions\InvalidStorageConfigurationException;
use Ephort\ResilientStorage\State\BackendFailureClassifier;
use Illuminate\Process\Exceptions\ProcessTimedOutException;
use League\Flysystem\FilesystemOperationFailed;
use ReflectionMethod;
use Symfony\Component\Process\Exception\ProcessSignaledException;
use Symfony\Component\Process\Exception\ProcessTimedOutException as SymfonyTimeout;
use Throwable;

final class ProviderFailureClassifier
{
    private const string PERMANENT = <<<'REGEX'
        ~\b(?:
            access\s*denied|permission\s*denied|invalidaccesskeyid|signaturedoesnotmatch|invalidsignature|
            expiredtoken|invalidtoken|authentication|unauthorized|forbidden|no\s*credentials?|
            failed\sto\sconfigure|didn.t\sfind\ssection|unknown\sprovider|invalid\s*region|permanentredirect|
            no\s*such\s*bucket|bucket(?:\s+\S+)?\s+not\s+found|invalidbucketname|authorizationheadermalformed|
            insufficient\s*storage|quota\s*exceeded|storage\s*full|disk\s*full|no\sspace\sleft|
            bad\s*digest|invaliddigest|checksum\s*mismatch|hash\s*mismatch|corrupted\son\stransfer|
            invalid\s*configuration|invalid\s*credentials|storage\s*quota\s*exceeded|xminiostoragefull|
            (?:http(?:/[\d.]+)?|status(?:\s*code)?)[:=\s]+(?:401|403|507)
        )\b~ix
        REGEX;

    public static function exception(Throwable $failure): ProviderFailure
    {
        $classification = (new BackendFailureClassifier)->classify($failure, BackendOperation::HealthProbe);
        $local = null;
        $transport = false;
        $throttled = false;

        for ($cause = $failure; $cause !== null; $cause = $cause->getPrevious()) {
            $code = self::providerField($cause, 'getAwsErrorCode') ?? self::providerField($cause, 'getErrorCode');
            if ($cause instanceof InvalidStorageConfigurationException
                || $cause instanceof InvalidRcloneConfigurationException
                || (is_string($code) && preg_match(self::PERMANENT, $code))
                || self::permanentDiagnostic($cause)) {
                return ProviderFailure::Permanent;
            }

            if ($cause instanceof ProcessTimedOutException || $cause instanceof SymfonyTimeout) {
                $local = ProviderFailure::LocalTimeout;
            } elseif ($cause instanceof ProcessSignaledException) {
                $local = ProviderFailure::Signaled;
            }

            $status = self::providerField($cause, 'getStatusCode');
            $response = self::providerField($cause, 'getResponse');
            if (is_object($response)) {
                $status ??= self::providerField($response, 'getStatusCode');
            }
            $throttled = $throttled || $status === 429
                || (is_string($code) && BackendFailureClassifier::isThrottleCode($code));
            $transport = $transport || in_array($code, ['ServiceUnavailable', 'InternalError', 'RequestTimeout'], true)
                || (is_int($status) && $status >= 500 && $status <= 599)
                || is_a($cause, 'Psr\Http\Client\NetworkExceptionInterface')
                || is_a($cause, 'Illuminate\Http\Client\ConnectionException')
                || self::providerField($cause, 'isConnectionError') === true;
        }

        return match (true) {
            in_array($classification->type, [BackendFailureType::Authentication, BackendFailureType::Configuration, BackendFailureType::Capacity], true) => ProviderFailure::Permanent,
            $local !== null => $local,
            $classification->type === BackendFailureType::MissingObject => ProviderFailure::MissingObject,
            $throttled => ProviderFailure::Throttled,
            $transport => ProviderFailure::Unavailable,
            default => ProviderFailure::Unknown,
        };
    }

    private static function permanentDiagnostic(Throwable $cause): bool
    {
        // Flysystem embeds the caller's location in its message. Provider messages
        // can also contain request URLs: accept only a standalone diagnostic.
        $reason = $cause instanceof FilesystemOperationFailed
            ? self::providerField($cause, 'reason')
            : $cause->getMessage();
        if (! is_string($reason)) {
            return false;
        }

        $reason = trim($reason);

        return preg_match(self::PERMANENT, $reason, $matches) === 1 && $matches[0] === $reason;
    }

    private static function providerField(object $cause, string $method): mixed
    {
        if (! method_exists($cause, $method)) {
            return null;
        }

        $field = new ReflectionMethod($cause, $method);

        return $field->isPublic() && $field->getNumberOfRequiredParameters() === 0 ? $field->invoke($cause) : null;
    }

    public static function rclone(string $stderr, ?int $exitCode, string $fallback): ProviderFailure
    {
        if (preg_match(self::PERMANENT, $stderr ?: $fallback)) {
            return ProviderFailure::Permanent;
        }

        if ($exitCode === null || $exitCode < 1 || $exitCode >= 128) {
            return ProviderFailure::Unknown;
        }

        if (preg_match('/\b(slowdown|throttling(?:exception)?|requestlimitexceeded|too\s*many\s*requests|(?:http(?:\/[\d.]+)?|status(?:\s*code)?)[:=\s]+429)\b/i', $stderr)) {
            return ProviderFailure::Throttled;
        }

        // Only use transport diagnostics from a failed rclone invocation. A
        // generic retry exit, a bare timeout or a path containing 503 is insufficient.
        if (preg_match('/\b(?:http(?:\/[\d.]+)?|status(?:\s*code)?)[:=\s]+5\d\d(?=[\s,;:]|$)|\bapi error (?:ServiceUnavailable|InternalError|RequestTimeout)\b/i', $stderr)
            || preg_match('/\b(?:dial tcp|read tcp|write tcp|tls: handshake|lookup \S+ on \S+)[^\r\n]*(?:timeout|connection refused|connection reset|no such host|network is unreachable|no route to host)\b/i', $stderr)
            || ($exitCode === 5 && preg_match('/\b(?:connection refused|connection reset by peer|network is unreachable|i\/o timeout|connection timed out|could not resolve host|service unavailable)\s*$/i', $stderr))) {
            return ProviderFailure::Unavailable;
        }

        if (in_array($exitCode, [3, 4], true)
            && preg_match('/\b(?:(?:object|file|directory) not found|NoSuchKey)\s*$/i', $stderr)) {
            return ProviderFailure::MissingObject;
        }

        return in_array($exitCode, [1, 3, 4, 7], true) ? ProviderFailure::Permanent : ProviderFailure::Unknown;
    }
}
