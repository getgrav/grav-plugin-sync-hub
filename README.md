# Grav Sync Hub

Sync Hub is a small native server-sent events (SSE) hub for [Grav Sync](https://github.com/getgrav/grav-plugin-sync), plus the Grav plugin that makes it a Sync transport. It pushes comments, typing indicators, presence and collaborative editing updates to browsers the moment they happen, without each reader polling PHP every few seconds and without running Mercure.

The hub, `grav-sync-hub`, is a single static binary of about 3 MB written in Rust. It runs next to the site, PHP publishes to it, and browsers hold one plain `EventSource` connection to it. When the hub isn't running, Sync falls back to the next transport (polling by default) on its own.

## Why not Mercure?

Mercure works, and `sync-mercure` keeps working. For Grav it costs more than it gives:

- It is a Caddy build run from a generated Caddyfile, and it has no supervision unless you add some.
- Mercure 0.x and 1.x speak different JWT dialects, which means version probing, dual claims and resource identifier pinning on our side.
- Mercure 1.x dropped tokens in the URL, so browsers can't use the native `EventSource` and we maintain a 20 KB streaming fetch client (twice).
- Replay on reconnect needs its on-disk transport, which is broken in the pinned version.
- There is no Windows build, and local development needs a certificate dance.
- Typing and presence heartbeats still go browser to PHP to hub.

Sync Hub is built for what Grav needs: topic-scoped HMAC tokens that PHP mints without a JWT library, `Last-Event-ID` replay from memory, presence that browsers post straight to the hub (identity comes from the token, so it can't be faked), and a plain `EventSource` client of 8 KB (3.3 KB minified, 1.4 KB gzipped). Most real-time traffic never touches PHP.

## How it fits together

```
browser ── GET /events?topic=…&token=… ──────────────▶ grav-sync-hub ◀── POST /publish (Bearer secret) ── PHP (Sync)
browser ── POST /presence {token, topic, client_id, state} ─▶ (in memory: replay buffers, presence)
```

- PHP mints a short-lived token for a channel's topics when a page asks Sync for its client config (only when the channel lets that user subscribe; otherwise there is no hub config and the page keeps polling, where the pull asks the channel the same question), and publishes every Sync message to the hub.
- The browser opens `EventSource` on the hub with that token. Each event is `id: <n>` plus `data: {"topic", "event", "data", "ts"}`. Control events are `reset` (you missed something: refetch), `presence` and `auth-expired` (fetch a new token).
- Topics are Sync channel ids as they are, for example `comments-pro:blog/post` and `comments-pro:blog/post:typing`. Collaborative editing rooms use `sync:<room>:doc` and `sync:<room>:aw`.

## Requirements

- Grav 1.7.49 or later, or Grav 2.x, with the Sync plugin 1.1.9 or later. PHP 8.1 or later (Sync itself needs 8.1).
- A server where you can run a long-lived process: a VPS, a dedicated server, or a Mac or Linux machine for development. Release binaries exist for Linux (x86_64 and arm64, static), macOS (Apple silicon and Intel) and Windows (x86_64).
- Shared hosting that can't run a process doesn't need anything: leave the hub unconfigured and Sync keeps polling.

## Local development

```bash
bin/gpm install sync-hub
bin/plugin sync-hub install --dev-tls --host=mysite.test
bin/plugin sync-hub start
bin/plugin sync-hub status
```

`install` downloads the release for your machine, checks its SHA-256, puts it in `user/data/sync-hub/`, and writes `user/config/plugins/sync-hub.yaml` with two new random secrets. `--dev-tls` makes a certificate (with mkcert when it's installed, so browsers trust it, otherwise self-signed) and the hub serves HTTPS on `https://mysite.test:3002` directly, which an HTTPS site needs to avoid mixed content. Without `--host` the certificate and URL use `localhost`. In this setup the hub is on a different origin from the site, so `install --dev-tls` allows cross-origin use (`--origin=https://mysite.test` to name the site instead of any origin).

To test a hub you built yourself: `bin/plugin sync-hub install --from=/path/to/grav-sync-hub` (a binary or a release archive), or `bin/plugin sync-hub build`, which runs `cargo build --release` on the `hub/` source in a git checkout and installs the result.

If port 3002 is taken (another site's hub, say), `start` moves to the next free port and updates the settings.

## Production

1. Install the binary and settings, pointing browsers at a path on your own site:

   ```bash
   bin/plugin sync-hub install --public-url=https://example.com/.well-known/grav-sync
   ```

2. Run it as a service that starts at boot and restarts if it stops:

   ```bash
   bin/plugin sync-hub enable
   ```

   On Linux this writes a systemd unit (a user unit, or a system unit running as the site's owner when you run it as root) with `Restart=always`; on macOS a launchd agent with `KeepAlive`. The service runs the binary directly with `--env-file user/data/sync-hub/hub.env`, a mode 0600 file holding the secrets and flags. `bin/plugin sync-hub disable` removes it. For a user unit on a server, `sudo loginctl enable-linger <user>` lets it start without you logged in.

3. Put the hub behind your web server on the same origin as the site (snippets below). Browsers then reach it at `https://example.com/.well-known/grav-sync/events`, no CORS is needed, and TLS is the web server's.

Other commands: `start`, `stop`, `status`, `logs` (the journal has the logs of a systemd service). `start`, `status` and `stop` check that the pid in `hub.pid` is this site's hub (its command line is the site's binary with the site's `hub.env`) before they count it as running or signal it, so a pid reused by another program after a crash is left alone. `install` puts a new binary next to the old one and runs `--version` on it first; a binary that doesn't run here is refused and the installed one stays.

### nginx

```nginx
location /.well-known/grav-sync/ {
    proxy_pass http://127.0.0.1:3002/;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_buffering off;
    proxy_cache off;
    proxy_read_timeout 24h;
    # Subscriber tokens are in the query string: keep them out of the access log.
    access_log off;
}
```

### Apache

```apache
# mod_proxy and mod_proxy_http
ProxyPass        /.well-known/grav-sync/ http://127.0.0.1:3002/ flushpackets=on timeout=86400
ProxyPassReverse /.well-known/grav-sync/ http://127.0.0.1:3002/
```

To keep tokens out of the access log, exclude the path from it, for example with `SetEnvIf Request_URI "^/\.well-known/grav-sync/" nolog` and `CustomLog ... combined env=!nolog`.

### Caddy

```caddy
handle_path /.well-known/grav-sync/* {
    reverse_proxy 127.0.0.1:3002 {
        flush_interval -1
    }
}
```

Caddy's access log is off unless you turn it on; if you do, skip this path.

### Cloudflare

SSE works through Cloudflare. Cloudflare closes a connection that sends nothing for 100 seconds; the hub sends a keepalive comment every 20 seconds (`GRAV_SYNC_HUB_KEEPALIVE`), so keep it under 100. Don't turn on anything that buffers responses for this path.

## Settings

In Admin2 (or `user/config/plugins/sync-hub.yaml`):

| Setting | Default | What it does |
| --- | --- | --- |
| `hub.public_url` | | Base URL browsers use, without `/events`. Blank switches the hub off. |
| `hub.internal_url` | `http://127.0.0.1:3002` | Base URL PHP publishes to. |
| `hub.socket` | | Unix socket PHP publishes through instead (the hub needs `--socket` with the same path). |
| `hub.listen` | `127.0.0.1:3002` | Where the hub listens (used by `start` and `enable`). |
| `hub.publisher_secret` | generated | PHP's publishing secret. |
| `hub.subscriber_secret` | generated | Signs browser tokens. Must differ from the publisher secret. |
| `token_ttl_seconds` | `600` | Browser token lifetime. |
| `presence_ttl_seconds` | `30` | How long a presence entry lives without a heartbeat. |
| `allowed_origins` | | Origins allowed cross-origin. Not needed behind a same-origin proxy. |
| `load_client` | `true` | Add `sync-hub-client.js` to frontend pages. |

Changes to `hub.listen`, the secrets, `allowed_origins` or `presence_ttl_seconds` reach the hub the next time it starts (`stop` then `start`, or `enable` again).

The hub binary also takes flags or environment variables directly; `grav-sync-hub --help` lists them all (replay buffer size and age, connection and topic limits, keepalive, body size, worker threads, log level, TLS files, Unix socket). To pass one of them through `start` and `enable`, add it under `hub.extra_env`, for example `GRAV_SYNC_HUB_MAX_CONNECTIONS: '20000'`.

## Security model

- **Two secrets.** The publisher secret lets PHP publish and read `/stats`; it never leaves the server. The subscriber secret signs browser tokens; the hub refuses to start when they are the same, so a token can never be turned into publishing rights.
- **Tokens.** `base64url(payload) . "." . base64url(HMAC-SHA256(subscriber_secret, base64url(payload)))`, with the payload `{v: 1, t: [topics], exp, sub?, name?, p?, jti}`. A token is minted only when the channel lets the user subscribe, names exact topics (no wildcards), expires (10 minutes by default), carries presence rights (`p`) only when the channel lets the user publish, and has a random id (`jti`). The hub checks the signature in constant time, the expiry, and that every topic a stream asks for is in the token.
- **Tokens in URLs.** `EventSource` can't send headers, so the token is in the query string, where proxies and access logs can record it. Tokens are short-lived and scoped to the topics one page needs; still, configure your proxy not to log `/events` query strings if that matters to you.
- **Identity.** A presence entry's `sub` and `name` come only from the token, never from the request body (the hub refuses a body with unknown fields). A client id belongs to the identity that first used it, so another user can't change or remove someone else's entry. Guests have no `sub`, so the hub can't tell one guest's entries from another's; it counts a guest's posts and entries by the token's `jti` instead.
- **When the token runs out** while a stream is open, the hub sends `event: auth-expired` and closes it, even when events are still waiting to be sent: nothing more goes out on an expired token. The client fetches a new token and resumes from its last event id.
- **Slow readers.** A stream whose queue overflows drops what it still had queued and gets `reset` before anything newer, so its last event id never moves past a gap.
- **Shutdown.** On SIGTERM or Ctrl-C the hub ends every stream, gives connections 5 seconds (`--shutdown-grace`) to finish, then exits. If a listener can't start (port taken, bad socket path, unreadable certificate) it exits at once with an error, so a service manager restarts it.
- **Limits.** 10,000 connections, 32 topics per stream, 256 KB publish bodies, 2 KB presence state. Presence is limited per holder (the signed-in user, or for a guest the token): 20 posts a second and 32 entries, whatever client ids they name, plus 1,000 entries per topic and 20,000 for the whole hub. Over a limit the hub answers 429. All adjustable (`--presence-rate`, `--presence-per-holder`, `--presence-per-topic`, `--presence-max`).

## Performance

Measured on an Apple M4 Max (14 cores) with the load client on the same machine, hub defaults (4 worker threads), 100 publishes a second for 30 seconds (`hub/examples/load.rs`):

| Subscribers | Delivered | Latency p50 / p99 | Hub CPU | Hub memory |
| --- | --- | --- | --- | --- |
| 5,000 on one topic (500,000 deliveries a second) | 15,000,000 of 15,000,000, no resets | 43 ms / 64 ms | 1.7 cores | 172 MiB with every stream open |
| 1,000 topics with 5 each | 15,000 of 15,000 | 0.17 ms / 2.2 ms | 3% of a core | 172 MiB |

Memory is about 34 KB per open stream, almost all of it connection buffers. On one busy topic latency is the time it takes to write one event to every stream; real sites spread readers over many pages, which is the second row.

## Limits

- One process on one machine, everything in memory. A restart drops the replay buffers and presence: clients reconnect, receive `reset`, and refetch their state.
- Replay keeps the last 200 events per topic for up to 10 minutes. A client that was away longer gets `reset` instead.
- Every stream gets events in id order, across all of its topics, replay included: one lock orders publishes and the start of each stream. A client never sees an id lower than one it already has, so resuming from its last id can't skip anything.

## Using the hub from a plugin

Through Sync (the usual way): register a channel, publish with `$grav['sync']->publish()`, and hand `$grav['sync']->clientConfigFor($channelId, $user)` to the browser. When the hub is the active transport, `transports.hub` in that config holds `{transport: 'hub', url, token, topics, presenceUrl, presenceTtl, expiresAt, apiVersion: 1}`.

In the browser:

```js
var hub = GravSyncHub.connect(config, {           // the whole Sync config, or its `hub` entry
  onEvent: function (name, data, topic, meta) {},  // a published message
  onPresence: function (entry) {},                 // {topic, client_id, identity: {sub, name}, state, rev} or {..., left: true}
  onReset: function () {},                         // missed events: refetch your state
  onError: function (err) {},                      // err.reason 'auth' or 'unreachable': fall back to polling
  getConfig: function () { return fetch(configUrl).then(function (r) { return r.json(); }); }
});
hub.setPresence('comments-pro:blog/post:typing', { typing: true, parent_id: 'c12' });
hub.leave('comments-pro:blog/post:typing');
hub.close();
```

With `getConfig`, the client renews its token by itself when the hub says it expired. `setPresence` posts straight to the hub, repeats the state every half TTL while it is set, and leaves on `pagehide`. Every presence change carries a revision (`rev`), and so does the snapshot (`GET /presence` answers `{topic, rev, entries}`) the client fetches on each connect and after a `reset`: a snapshot older than a change already reported can't bring back someone who left, and anyone missing from a newer snapshot is reported with `left: true`, so peers who went away while the stream was down are tidied up.

Directly: `$grav['sync_hub']` is a `HubClient` with `publish($topic, $event, $data)`, `publishBatch([...])`, `mintToken($topics, $sub, $name, $presence, $ttl)` and `stats()`.

**Guest names.** Guests get a token with no `sub` and no `name`. A plugin that knows a guest's display name (from its own form or cookie) can add it while the token is minted:

```php
public function onSyncHubTokenClaims(Event $event): void
{
    if (empty($event['claims']['sub']) && str_starts_with($event['channel']->id, 'myplugin:')) {
        $claims = $event['claims'];
        $claims['name'] = $this->guestNameFromSession();
        $event['claims'] = $claims;
    }
}
```

The event carries `channel`, `user`, `topics` and `claims` (`sub`, `name`, `presence`).

**Collaborative editing.** `POST /api/v1/sync/hub/token` with `{route, lang?}` returns a token for a page's room topics (`sync:<room>:doc` and `sync:<room>:aw`) after checking the user can read the page (`api.pages.read` and the page's own read rules), like `/sync/mercure/token`. Editing updates and awareness deltas pushed through Sync are forwarded to those topics as `{channel, bytes (base64), serverTimeMs, clientId}`.

## The hub

The source is in `hub/` (Rust: axum and tokio). It is left out of the plugin zip.

```bash
cd hub
cargo test
cargo clippy --all-targets -- -D warnings
cargo run -- --publisher-secret … --subscriber-secret …
scripts/build-release.sh          # every target into hub/dist/, with SHA-256 sums
# load test: 5,000 subscribers on one topic, 100 publishes a second for 30 seconds
cargo run --release --example load -- --publisher-secret … --subscriber-secret … --subscribers 5000 --topics 1 --rate 100 --seconds 30 --pid <hub pid>
```

Outside `hub/`, `node tests/js/presence-order.mjs` checks the client's presence ordering, and `php tests/php/access.php` and `php tests/php/cli.php <binary>` check token minting and the CLI against a Grav site (`GRAV_ROOT`, default `~/workspace/grav-api`).

Endpoints: `GET /events`, `POST /presence`, `GET /presence?topic=&token=`, `POST /publish`, `GET /stats` (publisher secret), `GET /healthz`. The optional Unix socket serves only `/publish`, `/stats` and `/healthz`.

## License

MIT, Trilby Media. See [LICENSE](LICENSE).
