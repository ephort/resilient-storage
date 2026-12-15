<?php

namespace Ephort\ResilientStorage\Enums;

enum ProviderFailure: string
{
    case Unavailable = 'unavailable';
    case Throttled = 'throttled';
    case Permanent = 'permanent';
    case MissingObject = 'missing_object';
    case LocalTimeout = 'local_timeout';
    case Signaled = 'signaled';
    case Unknown = 'unknown';
}
