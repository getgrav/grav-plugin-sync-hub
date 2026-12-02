<?php

declare(strict_types=1);

namespace Grav\Plugin\SyncHub;

use Grav\Common\Config\Config;
use Grav\Common\Grav;
use RuntimeException;

/**
 * Talks to a grav-sync-hub process: publishes events, mints subscriber
 * tokens and checks the hub is up. Available as $grav['sync_hub'] when the
 * plugin is enabled, so any plugin can use the hub directly as well as
 * through Sync's transport.
 *
 * Tokens are `base64url(payload) . "." . base64url(HMAC-SHA256(subscriber_secret, base64url(payload)))`
 * with the payload `{v: 1, t: [topics], exp, sub?, name?, p?, jti}`. The hub
 * takes a subscriber's identity (sub, name) from the token only, never from
 * anything the browser sends.
 */
final class HubClient
{
    /** Bumped on breaking changes to this class or the client config. */
    public const API_VERSION = 1;

    /** How long a health probe result is reused (seconds). */
    private const HEALTH_TTL = 30;

    /** Publish and probe timeout (seconds). */
    private const TIMEOUT = 2;

    private ?bool $reachable = null;

    public function __construct(
        private readonly Config $config,
    ) {
    }

    public function isEnabled(): bool
    {
        return (bool)$this->config->get('plugins.sync-hub.enabled');
    }

    /** Enabled, with the URLs and both secrets set. Says nothing about whether the hub is running. */
    public function isConfigured(): bool
    {
        return $this->isEnabled()
            && $this->publicUrl() !== ''
            && ($this->internalUrl() !== '' || $this->socketPath() !== '')
            && $this->publisherSecret() !== ''
            && $this->subscriberSecret() !== '';
    }

    /** Configured and answering its health check (cached for 30 s). */
    public function isAvailable(): bool
    {
        return $this->isConfigured() && $this->isReachable();
    }

    /** Base URL browsers use, without a trailing slash. */
    public function publicUrl(): string
    {
        return rtrim(trim((string)$this->config->get('plugins.sync-hub.hub.public_url', '')), '/');
    }

    /** Base URL PHP publishes to, without a trailing slash. */
    public function internalUrl(): string
    {
        return rtrim(trim((string)$this->config->get('plugins.sync-hub.hub.internal_url', '')), '/');
    }

    public function socketPath(): string
    {
        return trim((string)$this->config->get('plugins.sync-hub.hub.socket', ''));
    }

    public function eventsUrl(): string
    {
        return $this->publicUrl() . '/events';
    }

    public function presenceUrl(): string
    {
        return $this->publicUrl() . '/presence';
    }

    public function tokenTtl(): int
    {
        return max(60, (int)$this->config->get('plugins.sync-hub.token_ttl_seconds', 600));
    }

    public function presenceTtl(): int
    {
        return max(5, (int)$this->config->get('plugins.sync-hub.presence_ttl_seconds', 30));
    }

    private function publisherSecret(): string
    {
        return (string)$this->config->get('plugins.sync-hub.hub.publisher_secret', '');
    }

    private function subscriberSecret(): string
    {
        return (string)$this->config->get('plugins.sync-hub.hub.subscriber_secret', '');
    }

    /**
     * Mint a subscriber token.
     *
     * @param list<string> $topics   Topics the holder may subscribe to (and post presence on, with $presence).
     * @param string|null  $sub      Stable user id, e.g. the username. Leave null for guests.
     * @param string|null  $name     Display name shown to others in presence.
     * @param bool         $presence Whether the holder may post presence.
     * @param int|null     $ttl      Lifetime in seconds; defaults to token_ttl_seconds.
     */
    public function mintToken(array $topics, ?string $sub = null, ?string $name = null, bool $presence = false, ?int $ttl = null): string
    {
        $secret = $this->subscriberSecret();
        if ($secret === '') {
            throw new RuntimeException('sync-hub: subscriber_secret is not configured');
        }
        $payload = [
            'v' => 1,
            't' => array_values(array_unique(array_map('strval', $topics))),
            'exp' => time() + max(10, $ttl ?? $this->tokenTtl()),
        ];
        if ($sub !== null && $sub !== '') {
            $payload['sub'] = $sub;
        }
        if ($name !== null && $name !== '') {
            $payload['name'] = $name;
        }
        if ($presence) {
            $payload['p'] = true;
        }
        // A random id per token: the hub counts presence entries and rate
        // limits by `sub`, or by this for guests, who have no `sub`.
        $payload['jti'] = self::base64url(random_bytes(12));

        $encoded = self::base64url((string)json_encode($payload, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE));
        $signature = self::base64url(hash_hmac('sha256', $encoded, $secret, true));

        return $encoded . '.' . $signature;
    }

    /**
     * Publish one event. Returns the hub's event id.
     *
     * @param mixed $data Anything json_encode() takes.
     */
    public function publish(string $topic, string $event, mixed $data): int
    {
        $response = $this->send('POST', '/publish', [
            'topic' => $topic,
            'event' => $event,
            'data' => $data,
        ]);

        return (int)($response['id'] ?? 0);
    }

    /**
     * Publish several events in one request.
     *
     * @param list<array{topic: string, event?: string, data?: mixed}> $messages
     * @return list<int> Event ids, in order.
     */
    public function publishBatch(array $messages): array
    {
        if ($messages === []) {
            return [];
        }
        $response = $this->send('POST', '/publish', ['messages' => array_values($messages)]);

        return array_map('intval', (array)($response['ids'] ?? []));
    }

    /**
     * Hub counters (connections, topics, buffered events, presence entries,
     * uptime, version), or null when the hub can't be reached.
     *
     * @return array<string, mixed>|null
     */
    public function stats(): ?array
    {
        try {
            return $this->send('GET', '/stats');
        } catch (\Throwable) {
            return null;
        }
    }

    /** Health check, cached in Grav's cache for 30 seconds either way. */
    public function isReachable(): bool
    {
        if ($this->reachable !== null) {
            return $this->reachable;
        }
        $cache = $this->cache();
        $key = 'sync-hub-health-' . md5($this->internalUrl() . '|' . $this->socketPath());
        $cached = $cache?->fetch($key);
        if ($cached === 'up' || $cached === 'down') {
            return $this->reachable = ($cached === 'up');
        }
        $up = $this->probe();
        $cache?->save($key, $up ? 'up' : 'down', self::HEALTH_TTL);

        return $this->reachable = $up;
    }

    /** Forget the cached health answer (after start/stop, or a failed publish). */
    public function forgetHealth(): void
    {
        $this->reachable = null;
        $this->cache()?->delete('sync-hub-health-' . md5($this->internalUrl() . '|' . $this->socketPath()));
    }

    /** Ask the hub right now, bypassing the cache. */
    public function probe(): bool
    {
        try {
            [$status, $body] = $this->request('GET', '/healthz', null, false);
        } catch (\Throwable) {
            return false;
        }

        return $status === 200 && trim($body) === 'ok';
    }

    /**
     * One-line status for the settings page.
     */
    public static function statusLine(): string
    {
        try {
            $client = new self(Grav::instance()['config']);
        } catch (\Throwable) {
            return '';
        }
        if (!$client->isConfigured()) {
            return 'Not configured yet. Run `bin/plugin sync-hub install` on the server, or fill in the hub URLs and secrets below.';
        }
        $stats = $client->stats();
        if ($stats === null) {
            return 'The hub is not answering at ' . ($client->socketPath() ?: $client->internalUrl()) . '. Sync falls back to the next transport until it is back.';
        }

        return sprintf(
            'Running: version %s, up %s, %d open connection%s, %d topic%s, %d presence entr%s.',
            (string)($stats['version'] ?? '?'),
            self::duration((int)($stats['uptime_seconds'] ?? 0)),
            (int)($stats['connections'] ?? 0),
            ((int)($stats['connections'] ?? 0)) === 1 ? '' : 's',
            (int)($stats['topics'] ?? 0),
            ((int)($stats['topics'] ?? 0)) === 1 ? '' : 's',
            (int)($stats['presence_entries'] ?? 0),
            ((int)($stats['presence_entries'] ?? 0)) === 1 ? 'y' : 'ies'
        );
    }

    private static function duration(int $s): string
    {
        if ($s < 120) {
            return $s . ' s';
        }
        if ($s < 7200) {
            return intdiv($s, 60) . ' min';
        }
        if ($s < 172800) {
            return intdiv($s, 3600) . ' h';
        }

        return intdiv($s, 86400) . ' days';
    }

    /**
     * Authenticated JSON request; throws on a transport failure or a non-2xx answer.
     *
     * @param array<string, mixed>|null $body
     * @return array<string, mixed>
     */
    private function send(string $method, string $path, ?array $body = null): array
    {
        $secret = $this->publisherSecret();
        if ($secret === '') {
            throw new RuntimeException('sync-hub: publisher_secret is not configured');
        }
        try {
            [$status, $text] = $this->request($method, $path, $body, true);
        } catch (RuntimeException $e) {
            // The hub went away: stop offering it until the next probe says otherwise.
            $this->markDown();
            throw $e;
        }
        if ($status < 200 || $status > 299) {
            $reason = trim(substr($text, 0, 200));
            throw new RuntimeException("sync-hub: {$method} {$path} was refused ({$status})" . ($reason !== '' ? ": {$reason}" : ''));
        }
        $json = json_decode($text, true);

        return is_array($json) ? $json : [];
    }

    private function markDown(): void
    {
        $this->reachable = false;
        $this->cache()?->save('sync-hub-health-' . md5($this->internalUrl() . '|' . $this->socketPath()), 'down', self::HEALTH_TTL);
    }

    /**
     * @param array<string, mixed>|null $body
     * @return array{0: int, 1: string} status and body
     */
    private function request(string $method, string $path, ?array $body, bool $auth): array
    {
        $payload = $body === null ? '' : (string)json_encode($body, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        $headers = ['Content-Type: application/json', 'Connection: close'];
        if ($auth) {
            $headers[] = 'Authorization: Bearer ' . $this->publisherSecret();
        }

        $socket = $this->socketPath();
        if ($socket !== '') {
            return $this->requestUnix($socket, $method, $path, $headers, $payload);
        }

        $url = $this->internalUrl() . $path;
        if ($this->internalUrl() === '') {
            throw new RuntimeException('sync-hub: internal_url is not configured');
        }

        if (function_exists('curl_init')) {
            $ch = curl_init($url);
            $opts = [
                CURLOPT_CUSTOMREQUEST => $method,
                CURLOPT_RETURNTRANSFER => true,
                CURLOPT_HTTPHEADER => $headers,
                CURLOPT_CONNECTTIMEOUT => self::TIMEOUT,
                CURLOPT_TIMEOUT => self::TIMEOUT,
                // Never replay the secret to wherever a redirect points.
                CURLOPT_FOLLOWLOCATION => false,
            ];
            if ($payload !== '') {
                $opts[CURLOPT_POSTFIELDS] = $payload;
            }
            if ($this->insecureTls($url)) {
                $opts[CURLOPT_SSL_VERIFYPEER] = false;
                $opts[CURLOPT_SSL_VERIFYHOST] = 0;
            }
            curl_setopt_array($ch, $opts);
            $text = curl_exec($ch);
            $status = (int)curl_getinfo($ch, CURLINFO_HTTP_CODE);
            $error = curl_error($ch);
            if (!is_string($text)) {
                throw new RuntimeException("sync-hub: {$method} {$url} failed: {$error}");
            }

            return [$status, $text];
        }

        $ssl = $this->insecureTls($url) ? ['verify_peer' => false, 'verify_peer_name' => false, 'allow_self_signed' => true] : [];
        $ctx = stream_context_create([
            'http' => [
                'method' => $method,
                'header' => implode("\r\n", $headers),
                'content' => $payload,
                'timeout' => self::TIMEOUT,
                'ignore_errors' => true,
                'follow_location' => 0,
            ],
            'ssl' => $ssl,
        ]);
        $text = @file_get_contents($url, false, $ctx);
        if ($text === false) {
            $err = error_get_last();
            throw new RuntimeException("sync-hub: {$method} {$url} failed" . (isset($err['message']) ? ': ' . $err['message'] : ''));
        }
        $statusLine = (string)($http_response_header[0] ?? '');
        $status = preg_match('#^HTTP/\S+\s+(\d{3})#', $statusLine, $m) ? (int)$m[1] : 0;

        return [$status, $text];
    }

    /**
     * HTTP/1.0 over the hub's Unix socket. No curl needed, and the hub
     * closes the connection after one answer.
     *
     * @param list<string> $headers
     * @return array{0: int, 1: string}
     */
    private function requestUnix(string $socket, string $method, string $path, array $headers, string $payload): array
    {
        $errno = 0;
        $errstr = '';
        $conn = @stream_socket_client('unix://' . $socket, $errno, $errstr, self::TIMEOUT);
        if ($conn === false) {
            throw new RuntimeException("sync-hub: cannot connect to {$socket}: {$errstr}");
        }
        stream_set_timeout($conn, self::TIMEOUT);
        $request = "{$method} {$path} HTTP/1.0\r\nHost: localhost\r\n"
            . implode("\r\n", $headers) . "\r\n"
            . 'Content-Length: ' . strlen($payload) . "\r\n\r\n" . $payload;
        fwrite($conn, $request);
        $response = stream_get_contents($conn);
        $meta = stream_get_meta_data($conn);
        fclose($conn);
        if ($response === false || $response === '' || !empty($meta['timed_out'])) {
            throw new RuntimeException("sync-hub: no answer from {$socket}");
        }
        [$head, $text] = array_pad(explode("\r\n\r\n", $response, 2), 2, '');
        $status = preg_match('#^HTTP/\S+\s+(\d{3})#', $head, $m) ? (int)$m[1] : 0;

        return [$status, $text];
    }

    /**
     * A loopback hub serving its own local certificate (install --dev-tls)
     * can't be verified by PHP; there is nothing to intercept on loopback,
     * so verification is skipped there. `hub.internal_tls_insecure` set to
     * true or false overrides the detection.
     */
    private function insecureTls(string $url): bool
    {
        if (stripos($url, 'https://') !== 0) {
            return false;
        }
        $override = $this->config->get('plugins.sync-hub.hub.internal_tls_insecure');
        if ($override !== null && $override !== '') {
            return (bool)$override;
        }
        $host = trim((string)parse_url($url, PHP_URL_HOST), '[]');

        return $host === 'localhost' || $host === '::1' || str_starts_with($host, '127.');
    }

    private function cache(): ?\Grav\Common\Cache
    {
        try {
            $cache = Grav::instance()['cache'] ?? null;
        } catch (\Throwable) {
            return null;
        }

        return $cache instanceof \Grav\Common\Cache ? $cache : null;
    }

    public static function base64url(string $bytes): string
    {
        return rtrim(strtr(base64_encode($bytes), '+/', '-_'), '=');
    }
}
