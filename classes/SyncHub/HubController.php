<?php

declare(strict_types=1);

namespace Grav\Plugin\SyncHub;

use Grav\Plugin\Api\Controllers\AbstractApiController;
use Grav\Plugin\Api\Exceptions\ForbiddenException;
use Grav\Plugin\Api\Exceptions\NotFoundException;
use Grav\Plugin\Api\Exceptions\ValidationException;
use Grav\Plugin\Api\Response\ApiResponse;
use Grav\Plugin\Sync\RoomRegistry;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;

/**
 * API routes for the hub (registered only when the api plugin is loaded).
 *
 *   POST /sync/hub/token   { route, lang? }
 *     A token for one collaborative editing room, the hub counterpart of
 *     /sync/mercure/token. Same gate as pulling the page's content
 *     (api.pages.read plus the page's own read rules), so a user can't join
 *     a room for a page they can't read.
 *
 *   GET  /sync/hub/status
 *     The hub's counters for the settings page.
 */
class HubController extends AbstractApiController
{
    public function token(ServerRequestInterface $request): ResponseInterface
    {
        $this->requirePermission($request, 'api.pages.read');

        $client = $this->client();
        if (!$client->isAvailable()) {
            throw new NotFoundException('Sync Hub is not configured or not running.');
        }

        $body = $this->getRequestBody($request);
        $route = isset($body['route']) ? (string)$body['route'] : '';
        $lang = isset($body['lang']) ? (string)$body['lang'] : '';
        if ($route === '') {
            throw new ValidationException('`route` is required.');
        }
        $route = '/' . ltrim($route, '/');

        /** @var \Grav\Common\Page\Pages $pages */
        $pages = $this->grav['pages'];
        $pages->enablePages();
        $page = $pages->find($route);
        if (!$page) {
            throw new NotFoundException("Page not found at route: {$route}");
        }

        // The account may read pages in general; this page's own rules may
        // still refuse it. Scope caps and the api.access gate apply as well.
        if (!method_exists($this, 'authorizePageAction')) {
            throw new ForbiddenException('Room tokens need API plugin 1.0.16 or newer.');
        }
        $this->authorizePageAction($request, $page, 'read', 'api.pages.read');

        /** @var RoomRegistry $rooms */
        $rooms = $this->grav['sync_rooms'];
        $room = $rooms->roomFor($route, $lang ?: null, $page->template() ?: 'default');

        $user = $this->getUser($request);
        $claims = HubTransport::identityClaims($user);
        $topics = [HubTransport::roomTopic($room->id, 'doc'), HubTransport::roomTopic($room->id, 'aw')];
        $ttl = $client->tokenTtl();

        return ApiResponse::create([
            'transport' => 'hub',
            'url' => $client->eventsUrl(),
            'presenceUrl' => $client->presenceUrl(),
            'presenceTtl' => $client->presenceTtl(),
            'topic_doc' => $topics[0],
            'topic_aw' => $topics[1],
            'topics' => $topics,
            'token' => $client->mintToken($topics, $claims['sub'] ?? null, $claims['name'] ?? null, true, $ttl),
            'expires_in' => $ttl,
            'room' => $room->id,
            'apiVersion' => HubClient::API_VERSION,
        ]);
    }

    public function status(ServerRequestInterface $request): ResponseInterface
    {
        $this->requirePermission($request, 'api.config.read');

        $client = $this->client();
        $stats = $client->isConfigured() ? $client->stats() : null;

        return ApiResponse::create([
            'configured' => $client->isConfigured(),
            'running' => $stats !== null,
            'stats' => $stats,
            'summary' => HubClient::statusLine(),
        ]);
    }

    private function client(): HubClient
    {
        /** @var HubClient $client */
        $client = $this->grav['sync_hub'];
        return $client;
    }
}
