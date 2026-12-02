<?php

/**
 * Findings 11 and 12: the CLI only treats this site's own hub as running
 * (and only signals that one), and `install` keeps the working binary when
 * the new one doesn't run.
 *
 *   php tests/php/cli.php <path to a grav-sync-hub binary for this machine>
 *
 * Works in a temporary data folder, never the site's own.
 */

declare(strict_types=1);

use Grav\Plugin\Console\HubCommandBase;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Console\Style\SymfonyStyle;

$binary = realpath($argv[1] ?? '') ?: '';
$grav = require __DIR__ . '/bootstrap.php';
require_once __DIR__ . '/../../cli/HubCommandBase.php';

if (!is_file($binary)) {
    fwrite(STDERR, "usage: php tests/php/cli.php <grav-sync-hub binary>\n");
    exit(2);
}

$dir = sys_get_temp_dir() . '/sync-hub-cli-' . getmypid();
@mkdir($dir, 0755, true);

final class TestHubCommand extends HubCommandBase
{
    public static string $dir;

    protected function getDataDir(): string
    {
        return self::$dir;
    }

    public function call(string $method, ...$args)
    {
        return $this->{$method}(...$args);
    }
}
TestHubCommand::$dir = $dir;
$cmd = new TestHubCommand('sync-hub:test');
$io = new SymfonyStyle(new ArrayInput([]), $out = new BufferedOutput());
$bin = $cmd->call('binPath');
$env = $cmd->call('envFile');

$spawn = static function (array $argv): array {
    $proc = proc_open($argv, [0 => ['file', '/dev/null', 'r'], 1 => ['file', '/dev/null', 'w'], 2 => ['file', '/dev/null', 'w']], $pipes);
    $pid = proc_get_status($proc)['pid'];
    return [$proc, $pid];
};
$alive = static fn(int $pid): bool => posix_kill($pid, 0);

// ---------------------------------------------------------------- 12

$version = $cmd->call('installFrom', $binary);
check(preg_match('/^\d+\.\d+\.\d+/', $version) === 1, "install: a good binary installs ({$version})");
$good = hash_file('sha256', $bin);

// A file that isn't a program for this machine.
$bad = $dir . '/wrong-platform';
file_put_contents($bad, random_bytes(4096));
chmod($bad, 0755);
$threw = null;
try {
    $cmd->call('installFrom', $bad);
} catch (\RuntimeException $e) {
    $threw = $e->getMessage();
}
check($threw !== null, 'install: a binary that does not run is refused' . ($threw ? " ({$threw})" : ''));
check(hash_file('sha256', $bin) === $good, 'install: the working binary is still in place');
check(!file_exists($bin . '.new'), 'install: no staged file left behind');
check($cmd->call('binaryVersion') === $version, 'install: the kept binary still runs');

// A script that prints a version but isn't the hub doesn't pass either.
file_put_contents($bad, "#!/bin/sh\necho 'something 9.9.9'\n");
try {
    $cmd->call('installFrom', $bad);
    check(false, 'install: a program that is not the hub is refused');
} catch (\RuntimeException) {
    check(hash_file('sha256', $bin) === $good, 'install: a program that is not the hub is refused');
}

// ---------------------------------------------------------------- 11

// A stale pid file naming some other program.
[$sleeper, $sleepPid] = $spawn(['/bin/sleep', '30']);
file_put_contents($cmd->call('pidFile'), (string)$sleepPid);
check($cmd->call('runningPid') === 0, "pid: another program (pid {$sleepPid}) is not reported as the hub");
$cmd->call('stopProcess', $io);
usleep(200_000);
check($alive($sleepPid), 'pid: stop leaves the other program alone');
check(!is_file($cmd->call('pidFile')), 'pid: stop removes the stale pid file');
proc_terminate($sleeper);
proc_close($sleeper);

// Our hub for a different site (another env file) isn't ours either.
$port = (static function (): int {
    $s = stream_socket_server('tcp://127.0.0.1:0');
    $name = stream_socket_get_name($s, false);
    fclose($s);
    return (int)substr($name, strrpos($name, ':') + 1);
})();
file_put_contents($env, "GRAV_SYNC_HUB_PUBLISHER_SECRET=publisher-secret-for-cli\nGRAV_SYNC_HUB_SUBSCRIBER_SECRET=subscriber-secret-for-cli\nGRAV_SYNC_HUB_LISTEN=127.0.0.1:{$port}\n");
$otherEnv = $dir . '/other-site.env';
copy($env, $otherEnv);
file_put_contents($otherEnv, str_replace((string)$port, (string)($port + 1), (string)file_get_contents($otherEnv)));
[$other, $otherPid] = $spawn([$bin, '--env-file', $otherEnv]);
usleep(300_000);
file_put_contents($cmd->call('pidFile'), (string)$otherPid);
check($cmd->call('runningPid') === 0, 'pid: a hub run for another site is not ours');
$cmd->call('stopProcess', $io);
usleep(200_000);
check($alive($otherPid), "pid: stop leaves the other site's hub alone");
proc_terminate($other);
proc_close($other);

// This site's hub, started the way `start` starts it.
[$ours, $ourPid] = $spawn([$bin, '--env-file', $env]);
usleep(300_000);
file_put_contents($cmd->call('pidFile'), (string)$ourPid);
check($cmd->call('runningPid') === $ourPid, "pid: this site's hub is recognised (pid {$ourPid})");
$t = microtime(true);
$cmd->call('stopProcess', $io);
check(!$alive($ourPid) || proc_get_status($ours)['running'] === false, sprintf("pid: stop ends this site's hub (%.1f s)", microtime(true) - $t));
proc_close($ours);

check(HubCommandBase::isHubCommand('/d/grav-sync-hub --env-file /d/hub.env', '/d/grav-sync-hub', '/d/hub.env'), 'match: exact command line');
check(!HubCommandBase::isHubCommand('/usr/bin/vim /d/hub.env', '/d/grav-sync-hub', '/d/hub.env'), 'match: another program');
check(!HubCommandBase::isHubCommand('/d/grav-sync-hub --env-file /e/hub.env', '/d/grav-sync-hub', '/d/hub.env'), 'match: another site');

// Clean up.
foreach (glob($dir . '/*') ?: [] as $f) {
    @unlink($f);
}
@rmdir($dir);

finish('cli');
