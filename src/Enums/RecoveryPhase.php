<?php

namespace Ephort\ResilientStorage\Enums;

enum RecoveryPhase: string
{
    case Idle = 'idle';
    case Recovering = 'recovering';
    case Verifying = 'verifying';
    case Switching = 'switching';
    case Blocked = 'blocked';
}
