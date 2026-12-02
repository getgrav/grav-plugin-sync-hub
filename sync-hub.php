<?php

declare(strict_types=1);

namespace Grav\Plugin;

use Composer\Autoload\ClassLoader;
use Grav\Common\Plugin;
use Grav\Plugin\Sync\Transport\TransportRegistry;
use Grav\Plugin\SyncHub\HubClient;
use Grav\Plugin\SyncHub\HubController;
use Grav\Plugin\SyncHub\HubTransport;
use RocketTheme\Toolbox\Event\Event;

/**
 * Sync Hub: grav-sync-hub as a transport for Grav Sync.
 *
 *   $grav['sync_hub']            HubClient (publish, mintToken, stats) for any plugin
 *   onSyncRegisterTransports     registers the `hub` transport
 *   onSyncUpdate / onSyncAwareness  forwards collaborative editing updates
 *                                to the room's hub topics, like sync-mercure
 *   POST /sync/hub/token         room tokens for the collaborative editor (api plugin)
 *   GET  /sync/hub/status        hub counters (api plugin)
 *
 * The hub itself is a separate process, managed with `bin/plugin sync-hub`.
 */
class SyncHubPlugin extends Plugin
{
    public $features = [
        'blueprints' => 1000,
    ];

    public static function getSubscribedEvents(): array
    {
        return [
            'onPluginsInitialized'     => [['onPluginsInitialized', 1000]],
            // Ahead of sync-mercure (0); the transport's priority() is what
            // ranks it, this just keeps the registry listing ordered.
            'onSyncRegisterTransports' => [['onSyncRegisterTransports', 10]],
            'onSyncUpdate'             => ['onSyncUpdate', 0],
            'onSyncAwareness'          => ['onSyncAwareness', 0],
            'onSyncCapabilities'       => ['onSyncCapabilities', 0],
            'onApiRegisterRoutes'      => ['onApiRegisterRoutes', 0],
            'onAssetsInitialized'      => ['onAssetsInitialized', 0],
        ];
    }

    public function autoload(): ClassLoader
    {
        return require __DIR__ . '/autoload.php';
    }

    public function onPluginsInitialized(): void
    {
        if (!$this->config->get('plugins.sync-hub.enabled')) {
            return;
        }
        $this->grav['sync_hub'] = function (): HubClient {
            return new HubClient($this->config);
        };
    }

    public function onSyncRegisterTransports(Event $event): void
    {
        $client = $this->client();
        if ($client === null || !$client->isConfigured()) {
            return;
        }
        $registry = $event['transports'] ?? null;
        if ($registry instanceof TransportRegistry) {
            $registry->register(new HubTransport($client, $this->grav));
        }
    }

    /** A collaborative editing update: forward it to the room's doc topic. */
    public function onSyncUpdate(Event $event): void
    {
        $room = $event['room'] ?? null;
        $update = $event['update'] ?? null;
        if (!$room || !is_string($update) || $update === '') {
            return;
        }
        $this->publishRoom((string)$room, 'doc', $update, isset($event['clientId']) ? (string)$event['clientId'] : null);
    }

    /** An awareness delta (cursors, selections): forward it to the room's aw topic. */
    public function onSyncAwareness(Event $event): void
    {
        $room = $event['room'] ?? null;
        $b64 = $event['awarenessUpdateB64'] ?? null;
        if (!$room || !is_string($b64) || $b64 === '') {
            return;
        }
        $bytes = base64_decode($b64, true);
        if ($bytes === false || $bytes === '') {
            return;
        }
        $this->publishRoom((string)$room, 'aw', $bytes, isset($event['clientId']) ? (string)$event['clientId'] : null);
    }

    private function publishRoom(string $roomId, string $kind, string $bytes, ?string $clientId): void
    {
        $client = $this->client();
        if ($client === null || !$client->isAvailable()) {
            return;
        }
        try {
            $client->publish(HubTransport::roomTopic($roomId, $kind), $kind, [
                'channel' => $kind,
                'bytes' => base64_encode($bytes),
                'serverTimeMs' => (int)(microtime(true) * 1000),
                'clientId' => $clientId,
            ]);
        } catch (\Throwable $e) {
            $this->grav['log']->warning('[sync-hub] ' . $kind . ' publish failed: ' . $e->getMessage());
        }
    }

    public function onSyncCapabilities(Event $event): void
    {
        $client = $this->client();
        if ($client === null || !$client->isAvailable()) {
            return;
        }
        $caps = $event['capabilities'] ?? [];
        $caps['hub'] = [
            'url' => $client->eventsUrl(),
            'presenceUrl' => $client->presenceUrl(),
            'topic_prefix' => 'sync:',
            'apiVersion' => HubClient::API_VERSION,
        ];
        $event['capabilities'] = $caps;
    }

    public function onApiRegisterRoutes(Event $event): void
    {
        if (!$this->config->get('plugins.sync-hub.enabled')) {
            return;
        }
        /** @var \Grav\Plugin\Api\ApiRouteCollector $routes */
        $routes = $event['routes'];
        $routes->post('/sync/hub/token', [HubController::class, 'token']);
        $routes->get('/sync/hub/status', [HubController::class, 'status']);
    }

    /**
     * The browser client on frontend pages, so consumers can call
     * GravSyncHub.connect() without shipping their own copy.
     */
    public function onAssetsInitialized(): void
    {
        if (!$this->config->get('plugins.sync-hub.enabled') || $this->isAdmin()) {
            return;
        }
        if (!(bool)$this->config->get('plugins.sync-hub.load_client', true)) {
            return;
        }
        $this->grav['assets']->addJs('plugin://sync-hub/assets/js/sync-hub-client.js', ['group' => 'bottom', 'loading' => 'defer']);
    }

    private function client(): ?HubClient
    {
        return $this->grav->offsetExists('sync_hub') ? $this->grav['sync_hub'] : null;
    }
}
