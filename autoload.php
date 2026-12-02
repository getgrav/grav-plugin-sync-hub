<?php

declare(strict_types=1);

// The plugin has no Composer dependencies, so its classes are registered
// by hand. Used by sync-hub.php and the CLI commands.

use Composer\Autoload\ClassLoader;

$loader = new ClassLoader();
$loader->addPsr4('Grav\\Plugin\\SyncHub\\', __DIR__ . '/classes/SyncHub');
$loader->register();

return $loader;
