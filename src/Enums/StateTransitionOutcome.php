<?php

namespace Ephort\ResilientStorage\Enums;

enum StateTransitionOutcome: string
{
    case Applied = 'applied';
    case NoChange = 'no_change';
    case StaleEpoch = 'stale_epoch';
    case FallbackNotReady = 'fallback_not_ready';
    case InvalidPhase = 'invalid_phase';
    case RecoveryThresholdNotMet = 'recovery_threshold_not_met';
    case PreferredUnhealthy = 'preferred_unhealthy';
    case BacklogNotEmpty = 'backlog_not_empty';
    case VerificationMissing = 'verification_missing';
}
