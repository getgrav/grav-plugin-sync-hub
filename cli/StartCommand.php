<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

require_once __DIR__ . '/HubCommandBase.php';

class StartCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('start')->setDescription('Start the hub in the background');
    }

    protected function serve(): int
    {
        $io = $this->io();
        $changes = $this->ensureConfig();
        foreach ($changes as $c) {
            $io->writeln('Set ' . $c);
        }
        return $this->startProcess($io);
    }
}
