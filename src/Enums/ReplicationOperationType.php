<?php

namespace Ephort\ResilientStorage\Enums;

enum ReplicationOperationType: string
{
    case Copy = 'copy';
    case Delete = 'delete';
}
