<?php

namespace Ephort\ResilientStorage\Enums;

enum BackendFailureType: string
{
    case MissingObject = 'missing_object';
    case Unavailable = 'unavailable';
    case Throttled = 'throttled';
    case Authentication = 'authentication';
    case Configuration = 'configuration';
    case Capacity = 'capacity';
    case Unknown = 'unknown';
}
