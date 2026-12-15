<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Carbon;

it('freezes both package and Eloquent clocks including microseconds', function (): void {
    // Arrange
    $at = CarbonImmutable::parse('2026-09-11 12:00:00.123456');

    // Act
    setStorageTestNow($at);

    // Assert
    expect(CarbonImmutable::now()->format('Y-m-d H:i:s.u'))->toBe('2026-09-11 12:00:00.123456')
        ->and(Carbon::now()->format('Y-m-d H:i:s.u'))->toBe('2026-09-11 12:00:00.123456');
});
