<?php

namespace Ephort\ResilientStorage\Enums;

enum ReplicationStatus: string
{
    case Preparing = 'preparing';
    case Pending = 'pending';
    case Processing = 'processing';
    case Completed = 'completed';
    case Failed = 'failed';
    case Superseded = 'superseded';
    case Cancelled = 'cancelled';
}
