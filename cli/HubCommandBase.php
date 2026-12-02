<?php

declare(strict_types=1);

namespace Grav\Plugin\Console;

use Grav\Common\Grav;
use Grav\Console\ConsoleCommand;
use Grav\Plugin\SyncHub\HubClient;
use Symfony\Component\Console\Style\SymfonyStyle;
use Symfony\Component\Yaml\Yaml;

require_once __DIR__ . '/../autoload.php';

/**
 * Shared helpers for `bin/plugin sync-hub ...`. Everything the hub needs at
 * runtime lives in user/data/sync-hub: the binary, hub.env (secrets and
 * flags, mode 0600), the pid and log files, and the dev TLS certificate.
 */
abstract class HubCommandBase extends ConsoleCommand
{
    protected const DEFAULT_PORT = 3002;

    protected function io(): SymfonyStyle
    {
        return new SymfonyStyle($this->input, $this->output);
    }

    protected function config(): \Grav\Common\Config\Config
    {
        return Grav::instance()['config'];
    }

    protected function client(): HubClient
    {
        return new HubClient($this->config());
    }

    protected function getDataDir(): string
    {
        $base = (string)Grav::instance()['locator']->findResource('user-data://', true);
        return rtrim($base, '/') . '/sync-hub';
    }

    protected function ensureDataDir(): string
    {
        $dir = $this->getDataDir();
        if (!is_dir($dir)) {
            @mkdir($dir, 0755, true);
        }
        return $dir;
    }

    protected function binPath(): string
    {
        return $this->getDataDir() . '/grav-sync-hub' . (PHP_OS_FAMILY === 'Windows' ? '.exe' : '');
    }

    protected function envFile(): string
    {
        return $this->getDataDir() . '/hub.env';
    }

    protected function pidFile(): string
    {
        return $this->getDataDir() . '/hub.pid';
    }

    protected function logFile(): string
    {
        return $this->getDataDir() . '/hub.log';
    }

    protected function certPath(): string
    {
        return $this->getDataDir() . '/cert.pem';
    }

    protected function keyPath(): string
    {
        return $this->getDataDir() . '/key.pem';
    }

    /** A short id for this site, so two sites on one machine get separate services. */
    protected function siteId(): string
    {
        return substr(md5($this->getDataDir()), 0, 8);
    }

    protected function serviceName(): string
    {
        return 'grav-sync-hub-' . $this->siteId();
    }

    protected function launchdLabel(): string
    {
        return 'org.getgrav.sync-hub.' . $this->siteId();
    }

    protected function pidAlive(int $pid): bool
    {
        return $pid > 0 && function_exists('posix_kill') && @posix_kill($pid, 0);
    }

    /**
     * A live pid that is this site's hub: its command line is our binary
     * with our env file. After a crash the pid in the file can belong to
     * another process; that one is never reported as the hub or signalled.
     */
    protected function pidIsOurs(int $pid): bool
    {
        if (!$this->pidAlive($pid)) {
            return false;
        }
        $command = $this->processCommand($pid);
        return $command !== null && self::isHubCommand($command, $this->binPath(), $this->envFile());
    }

    /** Command line of a process, or null when it can't be read. */
    protected function processCommand(int $pid): ?string
    {
        $proc = "/proc/{$pid}/cmdline";
        if (is_readable($proc)) {
            $raw = (string)@file_get_contents($proc);
            return $raw === '' ? null : trim(str_replace("\0", ' ', $raw));
        }
        if (!function_exists('shell_exec')) {
            return null;
        }
        $out = @shell_exec('ps -ww -o command= -p ' . (int)$pid . ' 2>/dev/null');
        $out = is_string($out) ? trim($out) : '';
        return $out === '' ? null : $out;
    }

    /** `start` runs `<bin> --env-file <env>`; the env file path is this site's own. */
    public static function isHubCommand(string $command, string $bin, string $envFile): bool
    {
        return str_starts_with($command, $bin . ' ') && str_contains($command, ' --env-file ' . $envFile);
    }

    protected function runningPid(): int
    {
        $file = $this->pidFile();
        if (!is_file($file)) {
            return 0;
        }
        $pid = (int)trim((string)@file_get_contents($file));
        return $this->pidIsOurs($pid) ? $pid : 0;
    }

    protected function binaryVersion(?string $bin = null): ?string
    {
        $bin ??= $this->binPath();
        if (!is_file($bin) || !function_exists('shell_exec')) {
            return null;
        }
        $out = (string)@shell_exec(escapeshellarg($bin) . ' --version 2>/dev/null');
        return preg_match('/grav-sync-hub\s+(\S+)/', $out, $m) ? $m[1] : null;
    }

    protected function commandExists(string $cmd): bool
    {
        $out = [];
        $rc = 0;
        @exec('command -v ' . escapeshellarg($cmd) . ' 2>/dev/null', $out, $rc);
        return $rc === 0 && !empty($out);
    }

    protected function runShell(string $cmd): int
    {
        $rc = 0;
        passthru($cmd, $rc);
        return $rc;
    }

    // ------------------------------------------------------------ config

    /**
     * Always base user/config (never an environment overlay unless --env
     * names one that exists), so values written here aren't hidden later.
     */
    protected function userConfigPath(): string
    {
        $locator = Grav::instance()['locator'];
        $dir = '';
        $env = $this->input !== null && $this->input->hasOption('env') ? trim((string)$this->input->getOption('env')) : '';
        if ($env !== '') {
            $dir = (string)$locator->findResource('environment://config', true);
        }
        if ($dir === '') {
            $dir = (string)$locator->findResource('user://config', true);
        }
        return rtrim($dir, '/') . '/plugins/sync-hub.yaml';
    }

    /** @return array<string, mixed> */
    protected function readUserConfig(): array
    {
        $path = $this->userConfigPath();
        if (!is_file($path)) {
            return [];
        }
        try {
            $parsed = Yaml::parseFile($path);
        } catch (\Throwable) {
            return [];
        }
        return is_array($parsed) ? $parsed : [];
    }

    /** @param array<string, mixed> $data */
    protected function writeUserConfig(array $data): void
    {
        $path = $this->userConfigPath();
        @mkdir(dirname($path), 0755, true);
        $header = "# grav-plugin-sync-hub settings\n"
            . "# Written by `bin/plugin sync-hub`. Edit freely; these override the plugin's sync-hub.yaml.\n\n";
        file_put_contents($path, $header . Yaml::dump($data, 4, 2));
        @chmod($path, 0640);
        $this->bustConfigCache();
        // Keep this process in step with the file.
        foreach ($data as $k => $v) {
            $this->config()->set('plugins.sync-hub.' . $k, is_array($v) ? array_replace_recursive((array)$this->config()->get('plugins.sync-hub.' . $k, []), $v) : $v);
        }
    }

    protected function bustConfigCache(): void
    {
        $dir = (string)Grav::instance()['locator']->findResource('cache://compiled', true);
        if ($dir !== '' && is_dir($dir)) {
            foreach (glob($dir . '/config/*.php') ?: [] as $f) {
                @unlink($f);
            }
        }
    }

    /**
     * Fill in whatever is missing: both secrets (different from each other),
     * the listen address and the internal URL. Values already set are kept.
     *
     * @param array{public_url?: string|null, origins?: list<string>, dev_tls?: bool} $opts
     * @return list<string> what changed
     */
    protected function ensureConfig(array $opts = []): array
    {
        $data = $this->readUserConfig();
        $hub = (array)($data['hub'] ?? []);
        $changes = [];

        if (empty($hub['publisher_secret'])) {
            $hub['publisher_secret'] = bin2hex(random_bytes(32));
            $changes[] = 'hub.publisher_secret (generated)';
        }
        if (empty($hub['subscriber_secret']) || $hub['subscriber_secret'] === $hub['publisher_secret']) {
            $hub['subscriber_secret'] = bin2hex(random_bytes(32));
            $changes[] = 'hub.subscriber_secret (generated)';
        }
        if (empty($hub['listen'])) {
            $hub['listen'] = '127.0.0.1:' . self::DEFAULT_PORT;
            $changes[] = 'hub.listen (127.0.0.1:' . self::DEFAULT_PORT . ')';
        }
        $port = $this->portOf((string)$hub['listen']);
        $devTls = (bool)($opts['dev_tls'] ?? false);
        $scheme = $devTls ? 'https' : 'http';

        $wantInternal = $scheme . '://127.0.0.1:' . $port;
        if (empty($hub['internal_url']) || ($devTls && str_starts_with((string)$hub['internal_url'], 'http://127.0.0.1:'))) {
            if (($hub['internal_url'] ?? '') !== $wantInternal) {
                $hub['internal_url'] = $wantInternal;
                $changes[] = 'hub.internal_url (' . $wantInternal . ')';
            }
        }

        $public = $opts['public_url'] ?? null;
        if ($public !== null && $public !== '') {
            $hub['public_url'] = rtrim($public, '/');
            $changes[] = 'hub.public_url (' . $hub['public_url'] . ')';
        } elseif ($devTls && (empty($hub['public_url']) || str_starts_with((string)$hub['public_url'], 'http://localhost:'))) {
            $hub['public_url'] = 'https://localhost:' . $port;
            $changes[] = 'hub.public_url (https://localhost:' . $port . ')';
        } elseif (empty($hub['public_url'])) {
            $hub['public_url'] = 'http://localhost:' . $port;
            $changes[] = 'hub.public_url (http://localhost:' . $port . ', set your proxy URL for production)';
        }
        if ($devTls && empty($hub['dev_tls'])) {
            $hub['dev_tls'] = true;
            $changes[] = 'hub.dev_tls (on)';
        }

        if (!empty($opts['origins'])) {
            $data['allowed_origins'] = array_values(array_unique(array_merge((array)($data['allowed_origins'] ?? []), $opts['origins'])));
            $changes[] = 'allowed_origins (' . implode(', ', $data['allowed_origins']) . ')';
        }

        if ($changes === []) {
            return [];
        }
        $data['hub'] = $hub;
        if (!array_key_exists('enabled', $data)) {
            $data['enabled'] = true;
        }
        $this->writeUserConfig($data);
        return $changes;
    }

    protected function portOf(string $listen): int
    {
        $port = (int)substr($listen, (int)strrpos($listen, ':') + 1);
        return $port > 0 ? $port : self::DEFAULT_PORT;
    }

    protected function listenAddress(): string
    {
        $listen = trim((string)$this->config()->get('plugins.sync-hub.hub.listen', ''));
        return $listen !== '' ? $listen : '127.0.0.1:' . self::DEFAULT_PORT;
    }

    protected function portIsFree(string $host, int $port): bool
    {
        $host = str_contains($host, ':') && !str_starts_with($host, '[') ? '[' . $host . ']' : $host;
        $sock = @stream_socket_server("tcp://{$host}:{$port}");
        if ($sock === false) {
            return false;
        }
        fclose($sock);
        return true;
    }

    /**
     * Use the configured port, or the next free one when another process
     * (a second site's hub, say) already holds it. A move is written back
     * to listen, internal_url and public_url (when it names the same port).
     */
    protected function resolvePort(SymfonyStyle $io): int
    {
        $listen = $this->listenAddress();
        $host = substr($listen, 0, (int)strrpos($listen, ':')) ?: '127.0.0.1';
        $preferred = $this->portOf($listen);
        $port = $preferred;
        for ($p = $preferred; $p < $preferred + 20; $p++) {
            if ($this->portIsFree(trim($host, '[]'), $p)) {
                $port = $p;
                break;
            }
        }
        if ($port === $preferred) {
            return $port;
        }
        $data = $this->readUserConfig();
        $hub = (array)($data['hub'] ?? []);
        $hub['listen'] = $host . ':' . $port;
        foreach (['internal_url', 'public_url'] as $key) {
            $url = (string)($hub[$key] ?? $this->config()->get('plugins.sync-hub.hub.' . $key, ''));
            if ($url !== '' && (int)parse_url($url, PHP_URL_PORT) === $preferred) {
                $hub[$key] = preg_replace('#:' . $preferred . '(/|$)#', ':' . $port . '$1', $url, 1);
            }
        }
        $data['hub'] = $hub;
        $this->writeUserConfig($data);
        $io->note("Port {$preferred} is busy, so the hub moves to {$port} (settings updated).");
        return $port;
    }

    /**
     * Write hub.env (mode 0600) from the current settings. The hub reads it
     * with --env-file; systemd and launchd use the same file.
     */
    protected function writeEnvFile(): string
    {
        $cfg = $this->config();
        $env = [
            'GRAV_SYNC_HUB_LISTEN' => $this->listenAddress(),
            'GRAV_SYNC_HUB_PUBLISHER_SECRET' => (string)$cfg->get('plugins.sync-hub.hub.publisher_secret', ''),
            'GRAV_SYNC_HUB_SUBSCRIBER_SECRET' => (string)$cfg->get('plugins.sync-hub.hub.subscriber_secret', ''),
            'GRAV_SYNC_HUB_PRESENCE_TTL' => (string)max(5, (int)$cfg->get('plugins.sync-hub.presence_ttl_seconds', 30)),
        ];
        $origins = array_values(array_filter(array_map('trim', (array)$cfg->get('plugins.sync-hub.allowed_origins', []))));
        if ($origins !== []) {
            $env['GRAV_SYNC_HUB_ALLOWED_ORIGINS'] = implode(',', $origins);
        }
        $socket = trim((string)$cfg->get('plugins.sync-hub.hub.socket', ''));
        if ($socket !== '') {
            $env['GRAV_SYNC_HUB_SOCKET'] = $socket;
        }
        if ((bool)$cfg->get('plugins.sync-hub.hub.dev_tls', false) && is_file($this->certPath()) && is_file($this->keyPath())) {
            $env['GRAV_SYNC_HUB_TLS_CERT'] = $this->certPath();
            $env['GRAV_SYNC_HUB_TLS_KEY'] = $this->keyPath();
        }
        foreach ((array)$cfg->get('plugins.sync-hub.hub.extra_env', []) as $k => $v) {
            if (is_string($k) && preg_match('/^GRAV_SYNC_HUB_[A-Z_]+$/', $k)) {
                $env[$k] = (string)$v;
            }
        }

        $lines = "# Written by bin/plugin sync-hub. Holds secrets: keep it private.\n";
        foreach ($env as $k => $v) {
            $lines .= $k . '="' . str_replace(['\\', '"', "\n"], ['', '', ''], $v) . "\"\n";
        }
        $path = $this->envFile();
        $this->ensureDataDir();
        $old = umask(0077);
        file_put_contents($path, $lines);
        umask($old);
        @chmod($path, 0600);
        return $path;
    }

    // ------------------------------------------------------------ TLS (dev)

    /**
     * cert.pem and key.pem for localhost: mkcert when it's installed (browsers
     * trust it without warnings), otherwise a self-signed pair from openssl.
     *
     * Extra hostnames (a site's own *.test name, say) go into the certificate
     * too; asking for one the current certificate lacks makes a new one.
     *
     * @param list<string> $extraHosts
     * @return array{cert: string, key: string, tool: string}
     */
    protected function ensureCert(array $extraHosts = []): array
    {
        $cert = $this->certPath();
        $key = $this->keyPath();
        $hosts = array_values(array_unique(array_merge(['localhost', '127.0.0.1', '::1'], $extraHosts)));
        $hostsFile = $this->getDataDir() . '/cert-hosts.txt';
        $have = is_file($hostsFile) ? array_filter(explode("\n", (string)file_get_contents($hostsFile))) : ['localhost', '127.0.0.1', '::1'];
        if (is_file($cert) && is_file($key) && array_diff($hosts, $have) === []) {
            return ['cert' => $cert, 'key' => $key, 'tool' => 'reused'];
        }
        $this->ensureDataDir();
        @unlink($cert);
        @unlink($key);
        file_put_contents($hostsFile, implode("\n", $hosts) . "\n");
        if ($this->commandExists('mkcert')) {
            $cmd = 'mkcert -cert-file ' . escapeshellarg($cert) . ' -key-file ' . escapeshellarg($key)
                . ' ' . implode(' ', array_map('escapeshellarg', $hosts)) . ' 2>&1';
            exec($cmd, $out, $rc);
            if ($rc === 0 && is_file($cert) && is_file($key)) {
                @chmod($key, 0600);
                return ['cert' => $cert, 'key' => $key, 'tool' => 'mkcert'];
            }
        }
        if (!$this->commandExists('openssl')) {
            throw new \RuntimeException('Neither mkcert nor openssl is installed. Install one, or put cert.pem and key.pem in ' . $this->getDataDir());
        }
        $cmd = 'openssl req -x509 -newkey rsa:2048 -nodes -keyout ' . escapeshellarg($key)
            . ' -out ' . escapeshellarg($cert) . ' -days 825 -subj /CN=localhost'
            . ' -addext ' . escapeshellarg('subjectAltName=' . implode(',', array_map(
                static fn (string $h): string => filter_var($h, FILTER_VALIDATE_IP) ? 'IP:' . $h : 'DNS:' . $h,
                $hosts
            ))) . ' 2>/dev/null';
        exec($cmd, $out, $rc);
        if ($rc !== 0 || !is_file($cert) || !is_file($key)) {
            throw new \RuntimeException('openssl could not make a certificate.');
        }
        @chmod($key, 0600);
        return ['cert' => $cert, 'key' => $key, 'tool' => 'openssl'];
    }

    // ------------------------------------------------------------ process

    /** Start the hub in the background and wait for its health check. */
    protected function startProcess(SymfonyStyle $io): int
    {
        $bin = $this->binPath();
        if (!is_file($bin)) {
            $io->error('The hub is not installed. Run: bin/plugin sync-hub install');
            return 1;
        }
        if (($pid = $this->runningPid()) > 0) {
            $io->note("Already running (pid {$pid}).");
            return 0;
        }
        if ($this->client()->probe()) {
            $io->note('A hub already answers at ' . ($this->client()->socketPath() ?: $this->client()->internalUrl()) . ' (the service from `enable`?). Nothing started.');
            return 0;
        }
        @unlink($this->pidFile());
        $this->resolvePort($io);
        $env = $this->writeEnvFile();
        $log = $this->logFile();

        // `exec` makes the recorded pid the hub's own.
        $cmd = '(cd ' . escapeshellarg($this->getDataDir())
            . ' && exec ' . escapeshellarg($bin) . ' --env-file ' . escapeshellarg($env)
            . ' >> ' . escapeshellarg($log) . ' 2>&1) & echo $! > ' . escapeshellarg($this->pidFile());
        exec('(' . $cmd . ') > /dev/null 2>&1');

        $client = $this->client();
        for ($i = 0; $i < 30; $i++) {
            usleep(100_000);
            $pid = (int)trim((string)@file_get_contents($this->pidFile()));
            if ($pid > 0 && !$this->pidAlive($pid)) {
                break;
            }
            if ($client->probe()) {
                $client->forgetHealth();
                $io->success("Hub running (pid {$pid}) on " . $this->listenAddress() . '. Browsers connect to ' . $client->publicUrl());
                return 0;
            }
        }
        $io->error('The hub did not come up. Last log lines:');
        $io->writeln($this->tail(15));
        return 1;
    }

    protected function stopProcess(SymfonyStyle $io): int
    {
        $file = $this->pidFile();
        if (!is_file($file)) {
            $io->note('Not running (no pid file).');
            return 0;
        }
        $pid = (int)trim((string)file_get_contents($file));
        if (!$this->pidIsOurs($pid)) {
            @unlink($file);
            $note = $this->pidAlive($pid)
                ? "Not running (pid {$pid} is another program now; removed the stale pid file)."
                : 'Not running (removed a stale pid file).';
            $io->note($note);
            return 0;
        }
        @posix_kill($pid, SIGTERM);
        // The hub gives open streams 5 seconds, then exits.
        for ($i = 0; $i < 80 && $this->pidIsOurs($pid); $i++) {
            usleep(100_000);
        }
        if ($this->pidIsOurs($pid)) {
            @posix_kill($pid, SIGKILL);
        }
        @unlink($file);
        $this->client()->forgetHealth();
        $io->success("Stopped the hub (pid {$pid}).");
        return 0;
    }

    protected function tail(int $lines = 50): string
    {
        $file = $this->logFile();
        if (!is_file($file)) {
            return '(no log yet)';
        }
        $all = file($file, FILE_IGNORE_NEW_LINES) ?: [];
        return implode("\n", array_slice($all, -$lines));
    }

    // ------------------------------------------------------------ services

    /** 'launchd', 'systemd-system', 'systemd-user' or 'unsupported'. */
    protected function serviceManager(): string
    {
        if (PHP_OS_FAMILY === 'Darwin') {
            return $this->commandExists('launchctl') ? 'launchd' : 'unsupported';
        }
        if (PHP_OS_FAMILY === 'Linux' && $this->commandExists('systemctl')) {
            $root = function_exists('posix_getuid') && posix_getuid() === 0;
            return $root ? 'systemd-system' : 'systemd-user';
        }
        return 'unsupported';
    }

    protected function homeDir(): string
    {
        return rtrim((string)($_SERVER['HOME'] ?? getenv('HOME') ?: ''), '/');
    }

    protected function launchdPlistPath(): string
    {
        return $this->homeDir() . '/Library/LaunchAgents/' . $this->launchdLabel() . '.plist';
    }

    protected function systemdUnitPath(bool $system): string
    {
        return $system
            ? '/etc/systemd/system/' . $this->serviceName() . '.service'
            : $this->homeDir() . '/.config/systemd/user/' . $this->serviceName() . '.service';
    }

    protected function launchdDomain(): string
    {
        return 'gui/' . (function_exists('posix_getuid') ? posix_getuid() : (int)getmyuid());
    }

    // ------------------------------------------------------------ install

    /** Release archive name parts for this machine: [os, arch], or null when unsupported. */
    protected function platform(): ?array
    {
        $os = match (PHP_OS_FAMILY) {
            'Darwin' => 'darwin',
            'Linux' => 'linux',
            'Windows' => 'windows',
            default => null,
        };
        if ($os === null) {
            return null;
        }
        $machine = strtolower((string)php_uname('m'));
        $arch = in_array($machine, ['arm64', 'aarch64'], true) ? 'arm64' : (in_array($machine, ['x86_64', 'amd64'], true) ? 'x86_64' : null);
        return $arch === null ? null : [$os, $arch];
    }

    protected function httpGet(string $url): string|false
    {
        if (function_exists('curl_init')) {
            $ch = curl_init($url);
            curl_setopt_array($ch, [
                CURLOPT_RETURNTRANSFER => true,
                CURLOPT_FOLLOWLOCATION => true,
                CURLOPT_MAXREDIRS => 5,
                CURLOPT_TIMEOUT => 120,
                CURLOPT_USERAGENT => 'grav-plugin-sync-hub',
            ]);
            $body = curl_exec($ch);
            $code = (int)curl_getinfo($ch, CURLINFO_HTTP_CODE);
            return is_string($body) && $code >= 200 && $code < 300 ? $body : false;
        }
        $ctx = stream_context_create(['http' => ['follow_location' => 1, 'timeout' => 120, 'user_agent' => 'grav-plugin-sync-hub']]);
        return @file_get_contents($url, false, $ctx);
    }

    /**
     * Put a hub binary in place from a binary or a release archive
     * (.tar.gz or .zip). Returns the installed version, or throws.
     */
    protected function installFrom(string $source): string
    {
        $this->ensureDataDir();
        $target = $this->binPath();
        $tmp = $this->getDataDir() . '/_install';
        $this->rrmdir($tmp);
        @mkdir($tmp, 0755, true);
        try {
            if (preg_match('/\.(tar\.gz|tgz)$/', $source)) {
                exec('tar -xzf ' . escapeshellarg($source) . ' -C ' . escapeshellarg($tmp) . ' 2>&1', $out, $rc);
                if ($rc !== 0) {
                    throw new \RuntimeException('Could not unpack ' . $source . ': ' . implode(' ', $out));
                }
                $found = $tmp . '/' . basename($target);
            } elseif (str_ends_with($source, '.zip')) {
                $zip = new \ZipArchive();
                if ($zip->open($source) !== true || !$zip->extractTo($tmp)) {
                    throw new \RuntimeException('Could not unpack ' . $source);
                }
                $zip->close();
                $found = $tmp . '/' . basename($target);
            } else {
                $found = $source;
            }
            if (!is_file($found)) {
                throw new \RuntimeException('No ' . basename($target) . ' found in ' . $source);
            }
            // Stage next to the target and check it runs before replacing
            // anything: a wrong-platform build leaves the working hub alone.
            // Rename keeps a running hub on its old inode.
            $staged = $target . '.new';
            if (!@copy($found, $staged)) {
                throw new \RuntimeException('Could not copy the binary to ' . $staged);
            }
            @chmod($staged, 0755);
            $version = $this->binaryVersion($staged);
            if ($version === null) {
                @unlink($staged);
                throw new \RuntimeException('The new binary does not run on this machine (' . PHP_OS_FAMILY . ' ' . php_uname('m') . '); the installed one was kept.');
            }
            if (!@rename($staged, $target)) {
                @unlink($staged);
                throw new \RuntimeException('Could not move the binary into ' . $target);
            }
        } finally {
            $this->rrmdir($tmp);
        }
        return $version;
    }

    protected function rrmdir(string $dir): void
    {
        if (!is_dir($dir)) {
            return;
        }
        foreach (array_diff(scandir($dir) ?: [], ['.', '..']) as $f) {
            $p = $dir . '/' . $f;
            is_dir($p) && !is_link($p) ? $this->rrmdir($p) : @unlink($p);
        }
        @rmdir($dir);
    }
}
