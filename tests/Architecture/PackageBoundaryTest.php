<?php

arch('package code does not depend on an application namespace')
    ->expect('Ephort\ResilientStorage')
    ->not->toUse('App');

arch('package code uses storage adapters instead of cloud SDKs directly')
    ->expect('Ephort\ResilientStorage')
    ->not->toUse([
        'Aws',
        'Google\Cloud',
        'MicrosoftAzure',
    ]);

arch('queue and replication code uses standalone Illuminate components')
    ->expect([
        'Ephort\ResilientStorage\Contracts',
        'Ephort\ResilientStorage\Jobs',
        'Ephort\ResilientStorage\Replication',
    ])->not->toUse('Illuminate\Foundation');
