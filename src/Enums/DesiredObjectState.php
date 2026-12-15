<?php

namespace Ephort\ResilientStorage\Enums;

enum DesiredObjectState: string
{
    case Present = 'present';
    case Deleted = 'deleted';
}
