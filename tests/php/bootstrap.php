<?php

/**
 * Boots a Grav site from the command line for the harnesses in this folder,
 * the way bin/plugin does. The site is GRAV_ROOT, or ~/workspace/grav-api.
 * It must have sync and sync-hub installed (sync-hub may be a symlink to
 * this checkout).
 */

declare(strict_types=1);

use Grav\Common\Grav;
use Grav\Common\Processors\InitializeProcessor;

$root = rtrim((string)(getenv('GRAV_ROOT') ?: getenv('HOME') . '/workspace/grav-api'), '/');
if (!is_file($root . '/index.php')) {
    fwrite(STDERR, "No Grav site at {$root} (set GRAV_ROOT)\n");
    exit(2);
}
chdir($root);
define('GRAV_CLI', true);
define('GRAV_REQUEST_TIME', microtime(true));
$autoload = require $root . '/vendor/autoload.php';
date_default_timezone_set(@date_default_timezone_get());

$grav = Grav::instance(['loader' => $autoload]);
InitializeProcessor::initializeCli($grav);
// Only the plugins the harnesses need hear events: others may expect a
// full web request.
$keep = ['sync', 'sync-hub', 'sync-mercure'];
$events = $grav['events'];
foreach (['onPluginsInitialized', 'onSyncRegisterTransports', 'onSyncCheckAccess', 'onSyncHubTokenClaims'] as $name) {
    foreach ($events->getListeners($name) as $listener) {
        if (is_array($listener) && $listener[0] instanceof \Grav\Common\Plugin && !in_array($listener[0]->name, $keep, true)) {
            $events->removeListener($name, $listener);
        }
    }
}
// A site may keep sync (or sync-hub) switched off between tests: switch
// them on for this process only.
foreach (['sync' => 'SyncPlugin', 'sync-hub' => 'SyncHubPlugin'] as $name => $class) {
    if ($grav['config']->get("plugins.{$name}.enabled")) {
        continue;
    }
    $grav['config']->set("plugins.{$name}.enabled", true);
    $fqcn = '\\Grav\\Plugin\\' . $class;
    if (!class_exists($fqcn, false)) {
        require_once $root . "/user/plugins/{$name}/{$name}.php";
    }
    $plugin = new $fqcn($name, $grav, $grav['config']);
    $plugin->setConfig($grav['config']);
    $plugin->autoload();
    $events->addSubscriber($plugin);
}
$grav->fireEvent('onPluginsInitialized');

$failures = 0;
$checks = 0;

function check(bool $ok, string $what): void
{
    global $failures, $checks;
    $checks++;
    if (!$ok) {
        $failures++;
    }
    echo ($ok ? 'ok    ' : 'FAIL  ') . $what . "\n";
}

function finish(string $name): void
{
    global $failures, $checks;
    echo "{$name}: " . ($checks - $failures) . " of {$checks} passed\n";
    exit($failures === 0 ? 0 : 1);
}

return $grav;
