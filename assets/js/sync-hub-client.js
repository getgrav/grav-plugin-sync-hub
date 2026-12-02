/**
 * Grav Sync Hub browser client. Plain EventSource, no dependencies.
 *
 *   var hub = GravSyncHub.connect(config, {
 *     onEvent: function (name, data, topic, meta) {},  // meta: {id, ts}
 *     onPresence: function (entry) {},  // {topic, client_id, identity: {sub, name}, state, rev} or {..., left: true}
 *     onReset: function () {},          // events were missed: refetch your state
 *     onError: function (err) {},       // err.reason: 'auth' | 'unreachable'; refetch config or fall back to polling
 *     getConfig: function () {}         // optional: returns a Promise of a fresh config (new token)
 *   });
 *   hub.setPresence(topic, {typing: true});
 *   hub.leave(topic);
 *   hub.update(freshConfig);            // new token, same stream position
 *   hub.close();
 *
 * `config` is the `hub` entry of Sync's client config ({url, token, topics,
 * presenceUrl, ...}); passing the whole Sync config works too.
 *
 * Reconnects are the browser's own, resuming from the last event id. When
 * the token runs out the hub sends `auth-expired` and closes; the client
 * then calls getConfig() and carries on from where it was, or reports
 * {reason: 'auth'} through onError when there is no getConfig. A stream
 * that keeps failing reports {reason: 'unreachable'}.
 *
 * Presence: every change carries a revision from the hub, and so does the
 * snapshot fetched on each (re)connect. A snapshot older than a live change
 * already reported can't bring a departed peer back, and peers missing from
 * a newer snapshot are reported as left, so a reconnect tidies up anyone
 * who went away while the stream was down.
 */
(function (root) {
  'use strict';

  var MAX_FAILURES = 4;

  function randomId() {
    if (root.crypto && root.crypto.randomUUID) return root.crypto.randomUUID();
    return 'c' + Date.now().toString(36) + Math.random().toString(36).slice(2, 10);
  }

  function pick(config) {
    return config && config.transports && config.transports.hub ? config.transports.hub : config;
  }

  function connect(config, handlers) {
    handlers = handlers || {};
    var cfg = pick(config);
    var clientId = randomId();
    var es = null;
    var lastId = '';
    var failures = 0;
    var closed = false;
    var refreshing = false;
    var presence = {};      // topic -> state we hold
    var peers = {};         // topic -> client_id -> {rev, present, entry}, as reported to onPresence
    var snapRev = {};       // topic -> revision of the newest snapshot applied
    var sent = {};          // topic -> JSON of the last state posted
    var heartbeat = null;
    var flushTimer = null;
    var ttl = (cfg && cfg.presenceTtl) || 30;

    function call(name) {
      var fn = handlers[name];
      if (typeof fn !== 'function') return;
      try { fn.apply(null, Array.prototype.slice.call(arguments, 1)); } catch (e) { console.error('GravSyncHub ' + name, e); }
    }

    function streamUrl() {
      var u = new URL(cfg.url, root.location.href);
      (cfg.topics || []).forEach(function (t) { u.searchParams.append('topic', t); });
      u.searchParams.set('token', cfg.token);
      if (lastId) u.searchParams.set('lastEventId', lastId);
      return u.toString();
    }

    function open() {
      if (closed) return;
      if (es) es.close();
      es = new EventSource(streamUrl());
      es.onopen = function () {
        failures = 0;
        if (handlers.onPresence) snapshot();
      };
      es.onmessage = function (e) {
        if (e.lastEventId) lastId = e.lastEventId;
        var msg;
        try { msg = JSON.parse(e.data); } catch (err) { return; }
        call('onEvent', msg.event, msg.data, msg.topic, { id: e.lastEventId, ts: msg.ts });
      };
      es.addEventListener('presence', function (e) {
        var entry;
        try { entry = JSON.parse(e.data); } catch (err) { return; }
        applyLive(entry);
      });
      es.addEventListener('reset', function () {
        call('onReset');
        // Presence changes may have been dropped too.
        if (handlers.onPresence) snapshot();
      });
      es.addEventListener('auth-expired', function () { es.close(); renew('auth'); });
      es.onerror = function () {
        if (closed) return;
        failures++;
        // CLOSED means the browser gave up: the hub refused the request
        // (an expired or wrong token answers 401/403) or isn't there.
        if (es.readyState === EventSource.CLOSED) {
          renew(failures > MAX_FAILURES ? 'unreachable' : 'auth');
        } else if (failures > MAX_FAILURES) {
          es.close();
          fail('unreachable');
        }
      };
    }

    function fail(reason) {
      if (es) es.close();
      call('onError', { reason: reason });
    }

    // Fetch a fresh config (new token) and carry on from the same event id.
    function renew(reason) {
      if (closed || refreshing) return;
      if (typeof handlers.getConfig !== 'function' || reason === 'unreachable') {
        fail(reason);
        return;
      }
      refreshing = true;
      Promise.resolve()
        .then(function () { return handlers.getConfig(); })
        .then(function (fresh) {
          refreshing = false;
          fresh = pick(fresh);
          if (!fresh || fresh.transport !== 'hub' || !fresh.token) { fail(reason); return; }
          cfg = fresh;
          // A token that fails again straight away isn't a stale-token problem.
          setTimeout(open, failures > 1 ? 1000 * Math.min(failures, 10) : 0);
          flush(true);
        }, function () {
          refreshing = false;
          fail(reason);
        });
    }

    function presenceBody(topic, extra) {
      var body = { token: cfg.token, topic: topic, client_id: clientId };
      for (var k in extra) body[k] = extra[k];
      return JSON.stringify(body);
    }

    function post(topic, extra) {
      if (!cfg.presenceUrl) return;
      // text/plain needs no CORS preflight; the hub reads the body as JSON either way.
      fetch(cfg.presenceUrl, {
        method: 'POST',
        body: presenceBody(topic, extra),
        headers: { 'Content-Type': 'text/plain;charset=UTF-8' },
        keepalive: true,
        mode: 'cors',
        credentials: 'omit'
      }).then(function (r) {
        if (r.status === 401) renew('auth');
      }, function () { /* best effort */ });
    }

    // Post changed states now (at most every 250 ms, the hub allows 5/s per
    // client), and every state on heartbeats.
    function flush(all) {
      flushTimer = null;
      Object.keys(presence).forEach(function (topic) {
        var json = JSON.stringify(presence[topic]);
        if (all || sent[topic] !== json) {
          sent[topic] = json;
          post(topic, { state: presence[topic] });
        }
      });
    }

    function schedule() {
      if (!flushTimer) flushTimer = setTimeout(function () { flush(false); }, 250);
      if (!heartbeat) heartbeat = setInterval(function () { flush(true); }, Math.max(5, ttl / 2) * 1000);
    }

    function peerMap(topic) {
      return peers[topic] || (peers[topic] = {});
    }

    function applyLive(entry) {
      if (!entry || !entry.topic || !entry.client_id) return;
      var map = peerMap(entry.topic);
      var rev = +entry.rev || 0;
      var known = map[entry.client_id];
      // A snapshot already told us something newer about this peer.
      if (known && rev && known.rev >= rev) return;
      map[entry.client_id] = { rev: rev, present: !entry.left, entry: entry };
      call('onPresence', entry);
    }

    function applySnapshot(topic, snap) {
      var rev = +snap.rev || 0;
      // An older snapshot that arrived late has nothing we don't know.
      if (rev && snapRev[topic] && rev <= snapRev[topic]) return;
      if (rev) snapRev[topic] = rev;
      var map = peerMap(topic);
      var listed = {};
      snap.entries.forEach(function (entry) {
        entry.topic = topic;
        listed[entry.client_id] = true;
        var known = map[entry.client_id];
        if (known && known.rev >= (+entry.rev || 0)) return;
        map[entry.client_id] = { rev: +entry.rev || 0, present: true, entry: entry };
        call('onPresence', entry);
      });
      Object.keys(map).forEach(function (id) {
        var known = map[id];
        // Not in the snapshot and not changed since it was taken: gone.
        if (listed[id] || known.rev > rev) return;
        delete map[id];
        if (known.present) {
          call('onPresence', { topic: topic, client_id: id, identity: known.entry.identity || {}, left: true, rev: rev });
        }
      });
    }

    function snapshot() {
      if (!cfg.presenceUrl) return;
      (cfg.topics || []).forEach(function (topic) {
        var u = new URL(cfg.presenceUrl, root.location.href);
        u.searchParams.set('topic', topic);
        u.searchParams.set('token', cfg.token);
        fetch(u.toString(), { credentials: 'omit' })
          .then(function (r) { return r.ok ? r.json() : null; })
          .then(function (snap) {
            if (snap && snap.entries) applySnapshot(topic, snap);
          }, function () {});
      });
    }

    function leaveAll(beacon) {
      Object.keys(presence).forEach(function (topic) {
        var body = presenceBody(topic, { leave: true });
        if (!(beacon && navigator.sendBeacon && navigator.sendBeacon(cfg.presenceUrl, new Blob([body], { type: 'text/plain' })))) {
          post(topic, { leave: true });
        }
      });
      presence = {};
      sent = {};
    }

    function onPageHide() { leaveAll(true); }
    root.addEventListener('pagehide', onPageHide);

    if (!cfg || !cfg.url || !cfg.token) {
      setTimeout(function () { call('onError', { reason: 'config' }); }, 0);
    } else {
      open();
    }

    return {
      clientId: clientId,
      setPresence: function (topic, state) {
        presence[topic] = state || {};
        schedule();
      },
      leave: function (topic) {
        if (!(topic in presence)) return;
        delete presence[topic];
        delete sent[topic];
        post(topic, { leave: true });
      },
      update: function (fresh) {
        fresh = pick(fresh);
        if (!fresh || !fresh.token) return;
        cfg = fresh;
        failures = 0;
        open();
      },
      close: function () {
        if (closed) return;
        leaveAll(false);
        closed = true;
        if (es) es.close();
        clearTimeout(flushTimer);
        clearInterval(heartbeat);
        root.removeEventListener('pagehide', onPageHide);
      }
    };
  }

  root.GravSyncHub = { connect: connect, version: 1 };
})(window);
