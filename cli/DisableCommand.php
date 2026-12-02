<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

require_once __DIR__ . '/HubCommandBase.php';

/** Stop the service `enable` installed and remove its unit or plist. */
class DisableCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('disable')->setDescription('Stop and remove the hub service');
    }

    protected function serve(): int
    {
        $io = $this->io();
        switch ($this->serviceManager()) {
            case 'launchd':
                $plist = $this->launchdPlistPath();
                $target = $this->launchdDomain() . '/' . $this->launchdLabel();
                $loaded = $this->runShell('launchctl print ' . escapeshellarg($target) . ' > /dev/null 2>&1') === 0;
                if (!$loaded && !is_file($plist)) {
                    $io->note('No hub service is installed.');
                    return 0;
                }
                if ($this->runShell('launchctl bootout ' . escapeshellarg($target) . ' 2>/dev/null') !== 0 && is_file($plist)) {
                    $this->runShell('launchctl unload -w ' . escapeshellarg($plist) . ' 2>/dev/null');
                }
                @unlink($plist);
                $io->success('Removed ' . $plist);
                break;

            case 'systemd-user':
            case 'systemd-system':
                $system = $this->serviceManager() === 'systemd-system';
                $unit = $this->systemdUnitPath($system);
                if (!is_file($unit)) {
                    $io->note('No hub service is installed.');
                    return 0;
                }
                $ctl = $system ? 'systemctl' : 'systemctl --user';
                $this->runShell($ctl . ' disable --now ' . escapeshellarg($this->serviceName() . '.service') . ' 2>/dev/null');
                @unlink($unit);
                $this->runShell($ctl . ' daemon-reload');
                $io->success('Removed ' . $unit);
                break;

            default:
                $io->note('No systemd or launchd here, so there is no service to remove.');
        }
        $this->client()->forgetHealth();
        return 0;
    }
}
