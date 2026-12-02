<?php

declare(strict_types=1);

namespace Grav\Plugin\SyncHub;

use Grav\Common\Grav;
use Grav\Common\User\Interfaces\UserInterface;
use Grav\Plugin\Sync\Channel;
use Grav\Plugin\Sync\Message\AwarenessMessage;
use Grav\Plugin\Sync\Message\BroadcastMessage;
use Grav\Plugin\Sync\Message\CrdtMessage;
use Grav\Plugin\Sync\Message\Message;
use Grav\Plugin\Sync\MessageType;
use Grav\Plugin\Sync\Transport\TransportInterface;
use RocketTheme\Toolbox\Event\Event;

/**
 * Sync transport backed by grav-sync-hub.
 *
 * Topics are Sync channel ids, used as they are:
 *
 *   Broadcast: [<channel.id>] plus <channel.id>:<sub> for each entry in
 *              the channel's metadata.subscribeSubTopics (comments-pro
 *              pulls in its `:typing` awareness channel this way).
 *   Awareness: [<channel.id>]
 *   Crdt:      [sync:<roomId>:doc, sync:<roomId>:aw], the same split
 *              sync-mercure uses, so the collaborative editor needs one
 *              subscription per room.
 *
 * Every event a browser receives is `{topic, event, data, ts}`:
 *
 *   Broadcast: event = the message's event name (or "message"), data = payload.
 *   Awareness: event = "awareness", data = payload plus sourceClientId.
 *   Crdt:      event = "doc", data = {channel: "doc", bytes: base64, serverTimeMs, clientId}.
 *
 * Tokens are minted only when the channel allows the user to subscribe,
 * name exactly the channel's topics, and carry presence rights when the
 * channel allows the user to publish.
 */
final class HubTransport implements TransportInterface
{
    /** Sync's auto-registered CRDT channels are "editor-pro:<roomId>". */
    private const EDITOR_PRO_PREFIX = 'editor-pro:';

    public function __construct(
        private readonly HubClient $client,
        private readonly Grav $grav,
    ) {
    }

    public function id(): string
    {
        return 'hub';
    }

    public function name(): string
    {
        return 'Grav Sync Hub';
    }

    public function isAvailable(): bool
    {
        try {
            return $this->client->isAvailable();
        } catch (\Throwable) {
            return false;
        }
    }

    public function supportedMessageTypes(): array
    {
        return [
            MessageType::Crdt->value,
            MessageType::Broadcast->value,
            MessageType::Awareness->value,
        ];
    }

    /** Above Mercure (50) and Ably, below anything that deliberately outbids. */
    public function priority(): int
    {
        return 60;
    }

    public function publish(Channel $channel, Message $message): void
    {
        if ($message->type() !== $channel->messageType) {
            return;
        }

        switch (true) {
            case $message instanceof BroadcastMessage:
                $this->client->publish($channel->id, $message->eventName ?: 'message', $message->payload);
                return;

            case $message instanceof AwarenessMessage:
                $data = $message->payload;
                $data['sourceClientId'] = $message->sourceClientId;
                $this->client->publish($channel->id, 'awareness', $data);
                return;

            case $message instanceof CrdtMessage:
                $room = self::roomIdFromChannelId($channel->id);
                $this->client->publish(self::roomTopic($room, 'doc'), 'doc', [
                    'channel' => 'doc',
                    'bytes' => base64_encode($message->bytes),
                    'serverTimeMs' => (int)(microtime(true) * 1000),
                    'clientId' => $message->clientId,
                ]);
                return;
        }
    }

    public function clientConfig(Channel $channel, ?UserInterface $user): array
    {
        if (!$this->isAvailable()) {
            return [];
        }
        // The token is a subscription: never mint one the channel would
        // refuse. No config here means the consumer falls back to polling,
        // whose pull endpoint asks the channel the same question.
        if (!$this->allowed($channel, $user, 'subscribe')) {
            return [];
        }

        $topics = $this->topicsFor($channel);
        $claims = self::identityClaims($user);
        $claims['presence'] = $this->allowed($channel, $user, 'publish');

        // Consumers can adjust what goes into the token, for example a
        // guest's display name: set $event['claims']['name'].
        $event = new Event([
            'channel' => $channel,
            'user' => $user,
            'topics' => $topics,
            'claims' => $claims,
        ]);
        $this->grav->fireEvent('onSyncHubTokenClaims', $event);
        $claims = (array)$event['claims'];

        try {
            $ttl = $this->client->tokenTtl();
            $token = $this->client->mintToken(
                $topics,
                isset($claims['sub']) ? (string)$claims['sub'] : null,
                isset($claims['name']) ? (string)$claims['name'] : null,
                (bool)($claims['presence'] ?? false),
                $ttl
            );
        } catch (\Throwable) {
            return [];
        }

        return [
            'transport' => 'hub',
            'url' => $this->client->eventsUrl(),
            'token' => $token,
            'topics' => $topics,
            'presenceUrl' => $this->client->presenceUrl(),
            'presenceTtl' => $this->client->presenceTtl(),
            'expiresAt' => time() + $ttl,
            'apiVersion' => HubClient::API_VERSION,
        ];
    }

    /**
     * Topics a subscriber of this channel needs.
     *
     * @return list<string>
     */
    public function topicsFor(Channel $channel): array
    {
        switch ($channel->messageType) {
            case MessageType::Crdt:
                $room = self::roomIdFromChannelId($channel->id);
                return [self::roomTopic($room, 'doc'), self::roomTopic($room, 'aw')];

            case MessageType::Broadcast:
                $topics = [$channel->id];
                $extra = $channel->metadata['subscribeSubTopics'] ?? null;
                if (is_array($extra)) {
                    foreach ($extra as $sub) {
                        if (is_string($sub) && $sub !== '') {
                            $topics[] = $channel->id . ':' . $sub;
                        }
                    }
                }
                return $topics;

            default:
                return [$channel->id];
        }
    }

    public static function roomTopic(string $roomId, string $kind): string
    {
        return 'sync:' . $roomId . ':' . $kind;
    }

    /**
     * sub and name for a user: the username and display name when logged in,
     * nothing for guests.
     *
     * @return array{sub?: string, name?: string}
     */
    public static function identityClaims(?UserInterface $user): array
    {
        if ($user === null || !$user->authenticated) {
            return [];
        }
        $username = (string)($user->get('username') ?? '');
        if ($username === '') {
            return [];
        }
        $name = trim((string)($user->get('fullname') ?? ''));

        return ['sub' => $username, 'name' => $name !== '' ? $name : $username];
    }

    /** Sync's own access check for the channel; anything unexpected denies. */
    private function allowed(Channel $channel, ?UserInterface $user, string $action): bool
    {
        try {
            /** @var \Grav\Plugin\Sync\Sync $sync */
            $sync = $this->grav['sync'];
            return $sync->checkAccess($channel->id, $user, $action);
        } catch (\Throwable) {
            return false;
        }
    }

    private static function roomIdFromChannelId(string $channelId): string
    {
        return str_starts_with($channelId, self::EDITOR_PRO_PREFIX)
            ? substr($channelId, strlen(self::EDITOR_PRO_PREFIX))
            : $channelId;
    }
}
