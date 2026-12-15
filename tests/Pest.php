<?php

use Carbon\CarbonImmutable;
use Ephort\ResilientStorage\Tests\TestCase;
use Illuminate\Support\Carbon;

uses(TestCase::class)->in('Feature', 'Integration', 'Unit');

afterEach(function (): void {
    setStorageTestNow();
});

function setStorageTestNow(DateTimeInterface|string|null $at = null): void
{
    // Carbon 2 keeps separate clocks for package code and Eloquent timestamps.
    CarbonImmutable::setTestNow($at);
    Carbon::setTestNow($at);
}
