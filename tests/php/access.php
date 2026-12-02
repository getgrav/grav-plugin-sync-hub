<?php

/**
 * Finding 1: a subscriber token (hub) or JWT (Mercure) is issued only when
 * the channel allows the user to subscribe.
 *
 *   php tests/php/access.php [path to grav-plugin-sync-mercure]
 *
 * The hub doesn't need to be running: the client's health answer is set to
 * "up" directly. The Mercure check runs when sync-mercure is found (the
 * argument, or the site's own copy) and is skipped otherwise.
 */

declare(strict_types=1);

use Grav\Common\Config\Config;
use Grav\Plugin\Sync\Channel;
use Grav\Plugin\Sync\MessageType;
use Grav\Plugin\SyncHub\HubClient;
use Grav\Plugin\SyncHub\HubTransport;

$mercureArg = isset($argv[1]) ? (realpath($argv[1]) ?: $argv[1]) : null;
$grav = require __DIR__ . '/bootstrap.php';

/** @var \Grav\Plugin\Sync\Sync $sync */
$sync = $grav['sync'];

$rules = [
    // channel id => [subscribe allowed, publish allowed]
    'synchub-test:deny-all' => [false, false],
    'synchub-test:publish-only' => [false, true],
    'synchub-test:subscribe-only' => [true, false],
    'synchub-test:open' => [true, true],
];
foreach ($rules as $id => [$sub, $pub]) {
    if ($sync->getChannel($id) === null) {
        $sync->registerChannel(new Channel(
            id: $id,
            ownerPlugin: 'synchub-test',
            messageType: MessageType::Broadcast,
            authCallback: static fn($user, string $action): bool => $action === 'subscribe' ? $sub : ($action === 'publish' ? $pub : false),
        ));
    }
}

$config = new Config([
    'plugins' => [
        'sync-hub' => [
            'enabled' => true,
            'hub' => [
                'public_url' => 'https://hub.example.test',
                'internal_url' => 'http://127.0.0.1:1',
                'publisher_secret' => 'publisher-secret-for-harness',
                'subscriber_secret' => 'subscriber-secret-for-harness',
            ],
        ],
    ],
]);
$client = new HubClient($config);
(new ReflectionProperty(HubClient::class, 'reachable'))->setValue($client, true);
$hub = new HubTransport($client, $grav);

$claims = static function (string $token): array {
    [$payload] = explode('.', $token);
    return json_decode(base64_decode(strtr($payload, '-_', '+/')), true);
};

foreach ($rules as $id => [$sub, $pub]) {
    $cfg = $hub->clientConfig($sync->getChannel($id), null);
    if (!$sub) {
        check($cfg === [], "hub: no token for {$id} (subscribe denied)");
        continue;
    }
    check(($cfg['token'] ?? '') !== '', "hub: token for {$id}");
    $c = $claims($cfg['token']);
    check(($c['p'] ?? false) === $pub, "hub: presence right for {$id} is " . ($pub ? 'on' : 'off'));
    check(is_string($c['jti'] ?? null) && strlen($c['jti']) >= 16, "hub: {$id} token has a random jti");
}
$a = $claims($hub->clientConfig($sync->getChannel('synchub-test:open'), null)['token']);
$b = $claims($hub->clientConfig($sync->getChannel('synchub-test:open'), null)['token']);
check($a['jti'] !== $b['jti'], 'hub: two guest tokens have different jti');

// A signed-in user: username and display name go into the token.
$user = $grav['accounts']->load('synchub-harness-user');
$user->set('username', 'synchub-harness-user');
$user->set('fullname', 'Harness User');
$user->authenticated = true;
$c = $claims($hub->clientConfig($sync->getChannel('synchub-test:open'), $user)['token']);
check(($c['sub'] ?? null) === 'synchub-harness-user' && ($c['name'] ?? null) === 'Harness User', 'hub: a signed-in user\'s username and name are in the token');
$c = $claims($hub->clientConfig($sync->getChannel('synchub-test:open'), null)['token']);
check(!isset($c['sub']) && !isset($c['name']), 'hub: a guest token has no sub or name');

// Mercure.
$mercureDir = $mercureArg ?? (GRAV_ROOT . '/user/plugins/sync-mercure');
if (is_file($mercureDir . '/classes/SyncMercure/MercureTransport.php')) {
    if (!class_exists(\Grav\Plugin\SyncMercure\MercureTransport::class)) {
        require_once $mercureDir . '/vendor/autoload.php';
    }
    $mconfig = new Config([
        'plugins' => [
            'sync-mercure' => [
                'enabled' => true,
                'hub' => [
                    'public_url' => 'https://mercure.example.test/.well-known/mercure',
                    'subscriber_secret' => 'subscriber-secret-for-harness-0123456789abcdef',
                    'publisher_secret' => 'publisher-secret-for-harness-0123456789abcdef',
                    'protocol' => '1',
                ],
            ],
        ],
    ]);
    $mercure = new \Grav\Plugin\SyncMercure\MercureTransport(new \Grav\Plugin\SyncMercure\MercureBridge($mconfig));
    foreach ($rules as $id => [$sub]) {
        $cfg = $mercure->clientConfig($sync->getChannel($id), null);
        check($sub ? (($cfg['jwt'] ?? '') !== '') : $cfg === [], 'mercure: ' . ($sub ? 'JWT' : 'no JWT') . " for {$id}");
    }
} else {
    echo "skip  mercure (sync-mercure not found)\n";
}

finish('access');
