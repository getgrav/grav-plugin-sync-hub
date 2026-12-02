<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

require_once __DIR__ . '/HubCommandBase.php';

class StopCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('stop')->setDescription('Stop a hub started with `start`');
    }

    protected function serve(): int
    {
        return $this->stopProcess($this->io());
    }
}
