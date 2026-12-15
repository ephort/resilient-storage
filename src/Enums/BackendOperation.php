<?php

namespace Ephort\ResilientStorage\Enums;

enum BackendOperation: string
{
    case Read = 'read';
    case Write = 'write';
    case Delete = 'delete';
    case Copy = 'copy';
    case List = 'list';
    case Metadata = 'metadata';
    case HealthProbe = 'health_probe';

    public function isObjectLookup(): bool
    {
        return in_array($this, [self::Read, self::Delete, self::Metadata], true);
    }
}
