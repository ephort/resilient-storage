<?php

namespace Ephort\ResilientStorage\Exceptions;

use LogicException;

final class StorageMutationInsideTransactionException extends LogicException {}
