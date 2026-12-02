<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

require_once __DIR__ . '/HubCommandBase.php';

class StatusCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('status')->setDescription('Show whether the hub is installed, running and reachable');
    }

    protected function serve(): int
    {
        $io = $this->io();
        $client = $this->client();
        $pid = $this->runningPid();
        $io->writeln('binary:    ' . (is_file($this->binPath()) ? $this->binPath() . ' (' . ($this->binaryVersion() ?? '?') . ')' : '<comment>not installed</comment>'));
        $io->writeln('process:   ' . ($pid > 0 ? "<info>running</info> pid {$pid}" : 'no hub started with `start`'));
        $io->writeln('public:    ' . ($client->publicUrl() ?: '<comment>not set</comment>'));
        $io->writeln('publishes: ' . ($client->socketPath() ?: $client->internalUrl()));
        $stats = $client->isConfigured() ? $client->stats() : null;
        if ($stats === null) {
            $io->writeln('hub:       <comment>not answering</comment>');
            return 1;
        }
        $io->writeln(sprintf(
            'hub:       <info>up</info> %s, %d s, %d connections, %d topics, %d buffered events, %d presence entries',
            $stats['version'] ?? '?',
            $stats['uptime_seconds'] ?? 0,
            $stats['connections'] ?? 0,
            $stats['topics'] ?? 0,
            $stats['buffered_events'] ?? 0,
            $stats['presence_entries'] ?? 0
        ));
        return 0;
    }
}
