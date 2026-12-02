<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

use Symfony\Component\Console\Input\InputOption;

require_once __DIR__ . '/HubCommandBase.php';

class LogsCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this
            ->setName('logs')
            ->setDescription('Print the end of the hub log (a hub run by systemd logs to the journal)')
            ->addOption('lines', 'n', InputOption::VALUE_REQUIRED, 'How many lines', '50');
    }

    protected function serve(): int
    {
        $this->output->writeln($this->tail(max(1, (int)$this->input->getOption('lines'))));
        return 0;
    }
}
