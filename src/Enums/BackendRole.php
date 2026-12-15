<?php

namespace Ephort\ResilientStorage\Enums;

enum BackendRole: string
{
    case Preferred = 'preferred';
    case Fallback = 'fallback';
}
