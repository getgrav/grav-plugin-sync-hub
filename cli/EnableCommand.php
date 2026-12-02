<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

use Symfony\Component\Console\Style\SymfonyStyle;

require_once __DIR__ . '/HubCommandBase.php';

/**
 * Run the hub as a service that starts at boot and restarts if it stops:
 * a systemd unit on Linux (a user unit, or a system unit when run as root)
 * or a launchd agent on macOS. The service reads its secrets from hub.env
 * (mode 0600) and runs the binary directly, with no PHP involved.
 */
class EnableCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('enable')->setDescription('Run the hub as a service (systemd or launchd) that starts at boot');
    }

    protected function serve(): int
    {
        $io = $this->io();
        $bin = $this->binPath();
        if (!is_file($bin)) {
            $io->error('The hub is not installed. Run: bin/plugin sync-hub install');
            return 1;
        }
        $manager = $this->serviceManager();
        if ($manager === 'unsupported') {
            $io->error('No systemd or launchd here. Run the hub under your own supervisor:');
            $io->writeln('  ' . $bin . ' --env-file ' . $this->envFile());
            return 1;
        }

        $this->ensureConfig();
        // A hub from `start`, or this site's service from an earlier
        // `enable`, would hold the port the service needs.
        if ($this->runningPid() > 0) {
            $this->stopProcess($io);
        }
        $this->stopService($manager);
        $this->resolvePort($io);
        $env = $this->writeEnvFile();

        $rc = match ($manager) {
            'launchd' => $this->enableLaunchd($io, $bin, $env),
            'systemd-user' => $this->enableSystemd($io, $bin, $env, false),
            'systemd-system' => $this->enableSystemd($io, $bin, $env, true),
        };
        if ($rc !== 0) {
            return $rc;
        }
        $client = $this->client();
        for ($i = 0; $i < 30 && !$client->probe(); $i++) {
            usleep(100_000);
        }
        $client->forgetHealth();
        if (!$client->probe()) {
            $io->warning('The service is installed but the hub is not answering yet. Check: bin/plugin sync-hub logs');
            return 1;
        }
        $io->success('The hub runs as a service and answers on ' . $this->listenAddress() . '.');
        $io->writeln('Remove it with: bin/plugin sync-hub disable');
        return 0;
    }

    /** Stop this site's service if it is loaded, and wait for its port to free up. */
    private function stopService(string $manager): void
    {
        if ($manager === 'launchd') {
            $this->runShell('launchctl bootout ' . $this->launchdDomain() . '/' . escapeshellarg($this->launchdLabel()) . ' 2>/dev/null');
        } elseif (is_file($this->systemdUnitPath($manager === 'systemd-system'))) {
            $ctl = $manager === 'systemd-system' ? 'systemctl' : 'systemctl --user';
            $this->runShell($ctl . ' stop ' . escapeshellarg($this->serviceName() . '.service') . ' 2>/dev/null');
        }
        $listen = $this->listenAddress();
        $host = trim(substr($listen, 0, (int)strrpos($listen, ':')) ?: '127.0.0.1', '[]');
        for ($i = 0; $i < 30 && !$this->portIsFree($host, $this->portOf($listen)); $i++) {
            usleep(100_000);
        }
    }

    private function enableSystemd(SymfonyStyle $io, string $bin, string $env, bool $system): int
    {
        $unitPath = $this->systemdUnitPath($system);
        @mkdir(dirname($unitPath), 0755, true);

        $user = '';
        if ($system) {
            // Run as whoever owns the site's data, not root.
            $owner = function_exists('posix_getpwuid') ? posix_getpwuid((int)fileowner($this->getDataDir())) : false;
            if ($owner && $owner['name'] !== 'root') {
                $group = function_exists('posix_getgrgid') ? posix_getgrgid((int)filegroup($this->getDataDir())) : false;
                $user = 'User=' . $owner['name'] . "\n" . ($group ? 'Group=' . $group['name'] . "\n" : '');
            }
        }

        $unit = "[Unit]\n"
            . 'Description=Grav Sync Hub (' . $this->getDataDir() . ")\n"
            . "After=network.target\n\n"
            . "[Service]\n"
            . "Type=simple\n"
            . $user
            . 'WorkingDirectory=' . $this->getDataDir() . "\n"
            . 'EnvironmentFile=' . $env . "\n"
            . 'ExecStart=' . $bin . "\n"
            . "Restart=always\n"
            . "RestartSec=2\n"
            . "LimitNOFILE=65536\n"
            . "NoNewPrivileges=true\n\n"
            . "[Install]\n"
            . 'WantedBy=' . ($system ? 'multi-user.target' : 'default.target') . "\n";
        file_put_contents($unitPath, $unit);
        $io->writeln('Wrote <info>' . $unitPath . '</info>');

        $ctl = $system ? 'systemctl' : 'systemctl --user';
        $svc = escapeshellarg($this->serviceName() . '.service');
        $this->runShell($ctl . ' daemon-reload');
        if ($this->runShell($ctl . ' enable --now ' . $svc) !== 0) {
            $io->error('systemctl enable failed. Look at: ' . $ctl . ' status ' . $this->serviceName());
            return 1;
        }
        // Restart picks up a new binary or env file when the unit already ran.
        $this->runShell($ctl . ' restart ' . $svc);
        if (!$system) {
            $me = function_exists('posix_getpwuid') ? (posix_getpwuid(posix_getuid())['name'] ?? '') : (string)getenv('USER');
            if ($this->runShell('loginctl enable-linger ' . escapeshellarg($me) . ' 2>/dev/null') !== 0) {
                $io->note("So the hub starts at boot without you logged in, run:\n  sudo loginctl enable-linger {$me}");
            }
        }
        $io->writeln('Status: ' . $ctl . ' status ' . $this->serviceName());
        $io->writeln('Logs:   journalctl ' . ($system ? '' : '--user ') . '-u ' . $this->serviceName() . ' -f');
        return 0;
    }

    private function enableLaunchd(SymfonyStyle $io, string $bin, string $env): int
    {
        $plistPath = $this->launchdPlistPath();
        @mkdir(dirname($plistPath), 0755, true);
        $esc = static fn (string $s): string => htmlspecialchars($s, ENT_XML1 | ENT_QUOTES, 'UTF-8');
        $label = $this->launchdLabel();

        $plist = '<?xml version="1.0" encoding="UTF-8"?>' . "\n"
            . '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">' . "\n"
            . "<plist version=\"1.0\">\n<dict>\n"
            . '  <key>Label</key><string>' . $esc($label) . "</string>\n"
            . "  <key>ProgramArguments</key>\n  <array>\n"
            . '    <string>' . $esc($bin) . "</string>\n"
            . "    <string>--env-file</string>\n"
            . '    <string>' . $esc($env) . "</string>\n"
            . "  </array>\n"
            . '  <key>WorkingDirectory</key><string>' . $esc($this->getDataDir()) . "</string>\n"
            . "  <key>RunAtLoad</key><true/>\n"
            . "  <key>KeepAlive</key><true/>\n"
            . "  <key>ThrottleInterval</key><integer>2</integer>\n"
            . "  <key>SoftResourceLimits</key><dict><key>NumberOfFiles</key><integer>65536</integer></dict>\n"
            . '  <key>StandardOutPath</key><string>' . $esc($this->logFile()) . "</string>\n"
            . '  <key>StandardErrorPath</key><string>' . $esc($this->logFile()) . "</string>\n"
            . "</dict>\n</plist>\n";
        file_put_contents($plistPath, $plist);
        $io->writeln('Wrote <info>' . $plistPath . '</info>');

        $domain = $this->launchdDomain();
        $this->runShell('launchctl bootout ' . $domain . '/' . escapeshellarg($label) . ' 2>/dev/null');
        if ($this->runShell('launchctl bootstrap ' . $domain . ' ' . escapeshellarg($plistPath)) !== 0
            && $this->runShell('launchctl load -w ' . escapeshellarg($plistPath)) !== 0) {
            $io->error('launchctl could not load the agent. Look at: launchctl print ' . $domain . '/' . $label);
            return 1;
        }
        $io->writeln('Status: launchctl print ' . $domain . '/' . $label);
        return 0;
    }
}
