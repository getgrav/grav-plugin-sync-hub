<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

use Symfony\Component\Console\Input\InputOption;

require_once __DIR__ . '/HubCommandBase.php';

/**
 * Put the hub binary in user/data/sync-hub and write any missing settings.
 *
 *   bin/plugin sync-hub install                     download this machine's release and check its SHA-256
 *   bin/plugin sync-hub install --from=<file>       install a local build (a binary or a release archive)
 *   bin/plugin sync-hub install --dev-tls           also make a localhost certificate and serve HTTPS directly
 */
class InstallCommand extends HubCommandBase
{
    protected function configure(): void
    {
        $this
            ->setName('install')
            ->setDescription('Install the hub binary and write its settings')
            ->addOption('from', null, InputOption::VALUE_REQUIRED, 'Install from a local binary or release archive instead of downloading')
            ->addOption('release', null, InputOption::VALUE_REQUIRED, 'Release version to download (default: release_version in the settings)')
            ->addOption('dev-tls', null, InputOption::VALUE_NONE, 'Serve HTTPS directly with a localhost certificate (mkcert, or self-signed)')
            ->addOption('host', null, InputOption::VALUE_REQUIRED, 'With --dev-tls: a hostname for the certificate and public URL, e.g. mysite.test (default localhost)')
            ->addOption('public-url', null, InputOption::VALUE_REQUIRED, 'Base URL browsers use, e.g. https://example.com/.well-known/grav-sync')
            ->addOption('origin', null, InputOption::VALUE_REQUIRED | InputOption::VALUE_IS_ARRAY, 'Site origin allowed to use the hub cross-origin (repeatable)')
            ->addOption('force', null, InputOption::VALUE_NONE, 'Replace an installed binary');
    }

    protected function serve(): int
    {
        $io = $this->io();
        $this->ensureDataDir();

        $devTls = (bool)$this->input->getOption('dev-tls');
        $origins = array_values(array_filter((array)$this->input->getOption('origin')));
        if ($devTls && $origins === [] && (array)$this->config()->get('plugins.sync-hub.allowed_origins', []) === []) {
            // In development the hub sits on its own origin (https://localhost:3002),
            // so the site's pages need CORS. Tokens still gate every topic.
            $origins = ['*'];
        }
        $host = trim((string)($this->input->getOption('host') ?? ''));
        $publicUrl = $this->input->getOption('public-url');
        if ($devTls && $host !== '' && !$publicUrl) {
            $publicUrl = 'https://' . $host . ':' . $this->portOf($this->listenAddress());
        }
        $changes = $this->ensureConfig([
            'public_url' => $publicUrl,
            'origins' => $origins,
            'dev_tls' => $devTls,
        ]);
        if ($changes !== []) {
            $io->writeln('Settings written to <info>' . $this->userConfigPath() . '</info>:');
            foreach ($changes as $c) {
                $io->writeln('  - ' . $c);
            }
        }

        $bin = $this->binPath();
        $from = (string)($this->input->getOption('from') ?? '');
        if (is_file($bin) && $from === '' && !$this->input->getOption('force')) {
            $io->note('Hub already installed (' . ($this->binaryVersion() ?? 'unknown version') . '). Use --force to replace it.');
        } else {
            try {
                $version = $from !== '' ? $this->installLocal($from) : $this->download();
            } catch (\Throwable $e) {
                $io->error($e->getMessage());
                return 1;
            }
            $io->success("Installed grav-sync-hub {$version} at {$bin}");
            if ($this->runningPid() > 0) {
                $io->note('A hub is running with the old binary. Restart it: bin/plugin sync-hub stop && bin/plugin sync-hub start');
            }
        }

        if ($devTls) {
            try {
                $cert = $this->ensureCert($host !== '' ? [$host] : []);
                $io->writeln('TLS certificate (' . $cert['tool'] . '): ' . $cert['cert']);
                if ($cert['tool'] === 'openssl') {
                    $io->note('Self-signed certificate: open ' . $this->client()->publicUrl() . '/healthz once in each browser and accept it, or install mkcert and run install --dev-tls again after deleting cert.pem.');
                }
            } catch (\Throwable $e) {
                $io->warning($e->getMessage());
            }
        }

        $io->writeln('Next: <info>bin/plugin sync-hub start</info> (or <info>enable</info> to run it as a service).');
        return 0;
    }

    private function installLocal(string $from): string
    {
        $path = realpath($from) ?: $from;
        if (!is_file($path)) {
            throw new \RuntimeException("No such file: {$from}");
        }
        return $this->installFrom($path);
    }

    private function download(): string
    {
        $platform = $this->platform();
        if ($platform === null) {
            throw new \RuntimeException('No release for ' . PHP_OS_FAMILY . ' ' . php_uname('m') . '. Build the hub from source (hub/ in the plugin repository) and use --from.');
        }
        [$os, $arch] = $platform;
        $version = (string)($this->input->getOption('release') ?: $this->config()->get('plugins.sync-hub.release_version', '1.0.0'));
        $template = (string)$this->config()->get('plugins.sync-hub.release_url', '');
        if ($template === '') {
            throw new \RuntimeException('release_url is not set.');
        }
        $url = strtr($template, ['{version}' => $version, '{os}' => $os, '{arch}' => $arch]);
        if ($os === 'windows') {
            $url = preg_replace('/\.tar\.gz$/', '.zip', $url) ?? $url;
        }

        $this->output->writeln("Downloading {$url}");
        $archive = $this->httpGet($url);
        if ($archive === false) {
            throw new \RuntimeException("Download failed: {$url}");
        }
        $sums = $this->httpGet($url . '.sha256');
        if ($sums === false || !preg_match('/\b([a-f0-9]{64})\b/i', $sums, $m)) {
            throw new \RuntimeException("Could not fetch the checksum at {$url}.sha256, so the download was not installed.");
        }
        $actual = hash('sha256', $archive);
        if (!hash_equals(strtolower($m[1]), $actual)) {
            throw new \RuntimeException("Checksum mismatch for {$url}: expected {$m[1]}, got {$actual}. Not installed.");
        }
        $tmp = $this->getDataDir() . '/download-' . bin2hex(random_bytes(4)) . (str_ends_with($url, '.zip') ? '.zip' : '.tar.gz');
        file_put_contents($tmp, $archive);
        try {
            return $this->installFrom($tmp);
        } finally {
            @unlink($tmp);
        }
    }
}
