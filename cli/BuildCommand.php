<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

require_once __DIR__ . '/HubCommandBase.php';

/**
 * For developers: build the hub from the plugin's hub/ source with cargo
 * and install the result. Release zips don't carry the source.
 */
class BuildCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this->setName('build')->setDescription('Build the hub from source with cargo and install it (developers)');
    }

    protected function serve(): int
    {
        $io = $this->io();
        $manifest = dirname(__DIR__) . '/hub/Cargo.toml';
        if (!is_file($manifest)) {
            $io->error('The hub source is not here (hub/Cargo.toml). It is in the git repository, not the release zip.');
            return 1;
        }
        if (!$this->commandExists('cargo')) {
            $io->error('cargo is not installed. See https://rustup.rs');
            return 1;
        }
        $rc = $this->runShell('cargo build --release --manifest-path ' . escapeshellarg($manifest));
        if ($rc !== 0) {
            $io->error('cargo build failed.');
            return 1;
        }
        $built = dirname($manifest) . '/target/release/grav-sync-hub' . (PHP_OS_FAMILY === 'Windows' ? '.exe' : '');
        try {
            $version = $this->installFrom($built);
        } catch (\Throwable $e) {
            $io->error($e->getMessage());
            return 1;
        }
        $this->ensureConfig();
        $io->success("Built and installed grav-sync-hub {$version}.");
        return 0;
    }
}
