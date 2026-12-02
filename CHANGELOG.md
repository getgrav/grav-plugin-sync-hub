# v1.0.0
## 12/02/2026

1. [](#new)
    * First release. `grav-sync-hub`, a small native server-sent events hub (Rust, about 3 MB, static Linux builds plus macOS and Windows), and the `hub` transport for Grav Sync that uses it: comments, typing, presence and collaborative editing updates pushed to browsers without polling PHP and without Mercure
    * Topic-scoped HMAC tokens minted in PHP only for users the channel lets subscribe, events in order across every topic of a stream, `Last-Event-ID` replay from memory with a `reset` event when a client missed too much, and an `auth-expired` event so clients renew their token and carry on from where they were
    * Presence (typing, viewing) posted by browsers straight to the hub, with the person's identity taken only from their token, limits per person (or guest token), per topic and per hub, and revisions so a late snapshot can't bring back someone who left
    * `GravSyncHub.connect()`, a dependency-free browser client on plain `EventSource`
    * `bin/plugin sync-hub install | start | stop | status | logs | enable | disable | build`: downloads the release for the machine and checks its SHA-256 (or installs a local build), generates the secrets, picks a free port, makes a local HTTPS certificate for development, and runs the hub as a systemd or launchd service
    * `POST /api/v1/sync/hub/token` for collaborative editing rooms (honoring the page's own read rules), and the hub's status on the plugin's settings page
