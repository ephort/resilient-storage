<?php

namespace Ephort\ResilientStorage\Enums;

enum VisibilityStrategy: string
{
    case AclManaged = 'acl-managed';
    case BucketPolicyManaged = 'bucket-policy-managed';
}
