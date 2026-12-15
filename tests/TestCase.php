<?php

namespace Ephort\ResilientStorage\Tests;

use Ephort\ResilientStorage\ResilientStorageServiceProvider;
use Orchestra\Testbench\TestCase as Orchestra;

abstract class TestCase extends Orchestra
{
    public function migratePackageDatabase(): void
    {
        $this->artisan('migrate:fresh', [
            '--path' => dirname(__DIR__).'/database/migrations',
            '--realpath' => true,
        ])->assertSuccessful();
    }

    protected function defineEnvironment($app): void
    {
        if (getenv('DB_CONNECTION') !== 'mysql') {
            return;
        }

        $app['config']->set('database.connections.testing', [
            'driver' => 'mysql',
            'host' => getenv('DB_HOST') ?: '127.0.0.1',
            'port' => getenv('DB_PORT') ?: '3306',
            'database' => getenv('DB_DATABASE') ?: 'resilient_storage',
            'username' => getenv('DB_USERNAME') ?: 'root',
            'password' => getenv('DB_PASSWORD') ?: '',
            'charset' => 'utf8mb4',
            'collation' => 'utf8mb4_unicode_ci',
            'prefix' => '',
            'strict' => true,
        ]);
    }

    /**
     * @return array<class-string>
     */
    protected function getPackageProviders($app): array
    {
        return [
            ResilientStorageServiceProvider::class,
        ];
    }
}
