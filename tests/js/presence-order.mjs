// Presence ordering in sync-hub-client.js, with EventSource and fetch mocked.
// Run: node tests/js/presence-order.mjs
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import assert from 'node:assert/strict';

const source = readFileSync(fileURLToPath(new URL('../../assets/js/sync-hub-client.js', import.meta.url)), 'utf8');

function setup() {
  const streams = [];
  const fetches = []; // pending snapshot requests: {topic, resolve}
  class EventSource {
    constructor(url) {
      this.url = url;
      this.readyState = 0;
      this.listeners = {};
      streams.push(this);
    }
    addEventListener(name, fn) { (this.listeners[name] ||= []).push(fn); }
    close() { this.readyState = 2; }
    emit(name, data) { (this.listeners[name] || []).forEach((fn) => fn({ data: JSON.stringify(data) })); }
    open() { this.readyState = 1; this.onopen && this.onopen(); }
  }
  EventSource.CLOSED = 2;
  const window = {
    location: { href: 'https://site.test/blog/post' },
    addEventListener() {},
    removeEventListener() {},
    crypto: { randomUUID: () => 'me' },
  };
  const fetch = (url, opts) => {
    if (opts && opts.method === 'POST') return Promise.resolve({ status: 200 });
    const topic = new URL(url).searchParams.get('topic');
    return new Promise((resolve) => {
      fetches.push({ topic, resolve: (snap) => resolve({ ok: true, json: () => Promise.resolve(snap) }) });
    });
  };
  const context = { window, EventSource, fetch, URL, console, setTimeout, clearTimeout, setInterval, clearInterval, Promise, JSON, Object, Array };
  vm.runInNewContext(source, context);
  const seen = [];
  const hub = window.GravSyncHub.connect(
    { url: 'https://hub.test/events', presenceUrl: 'https://hub.test/presence', token: 't', topics: ['t:typing'] },
    { onPresence: (e) => seen.push(e) }
  );
  const flush = () => new Promise((r) => setTimeout(r, 0));
  // Peers as the consumer would track them from what it was told.
  const present = () => {
    const out = {};
    seen.forEach((e) => { if (e.left) delete out[e.client_id]; else out[e.client_id] = e.state; });
    return out;
  };
  return { streams, fetches, seen, hub, flush, present };
}

const peer = (id, rev, state = { typing: true }) => ({ client_id: id, identity: { name: id }, state, expires_in: 20, rev });

// 1. A live `left` arrives before an older snapshot resolves: no resurrection.
{
  const t = setup();
  t.streams[0].open();
  assert.equal(t.fetches.length, 1);
  t.streams[0].emit('presence', { topic: 't:typing', ...peer('bob', 105), left: true });
  t.fetches[0].resolve({ topic: 't:typing', rev: 104, entries: [peer('bob', 101)] });
  await t.flush();
  assert.deepEqual(t.present(), {}, 'bob left after the snapshot was taken');
}

// 2. A reconnect snapshot without a peer reports it as left.
{
  const t = setup();
  t.streams[0].open();
  t.fetches[0].resolve({ topic: 't:typing', rev: 200, entries: [peer('bob', 150), peer('eve', 160)] });
  await t.flush();
  assert.deepEqual(Object.keys(t.present()).sort(), ['bob', 'eve']);
  // Stream drops; bob leaves meanwhile; the browser reconnects.
  t.streams[0].open();
  t.fetches[1].resolve({ topic: 't:typing', rev: 260, entries: [peer('eve', 160)] });
  await t.flush();
  assert.deepEqual(Object.keys(t.present()), ['eve']);
  assert.equal(t.seen.at(-1).left, true);
  assert.equal(t.seen.at(-1).client_id, 'bob');
}

// 3. A live change newer than the snapshot is kept, even if the peer is missing from it.
{
  const t = setup();
  t.streams[0].open();
  t.streams[0].emit('presence', { topic: 't:typing', ...peer('amy', 310) });
  t.fetches[0].resolve({ topic: 't:typing', rev: 300, entries: [] });
  await t.flush();
  assert.deepEqual(Object.keys(t.present()), ['amy']);
}

// 4. Two snapshots resolving out of order: the older one changes nothing.
{
  const t = setup();
  t.streams[0].open();
  t.streams[0].open();
  t.fetches[1].resolve({ topic: 't:typing', rev: 500, entries: [] });
  await t.flush();
  t.fetches[0].resolve({ topic: 't:typing', rev: 400, entries: [peer('zed', 390)] });
  await t.flush();
  assert.deepEqual(t.present(), {});
}

// 5. A snapshot entry already reported live isn't reported twice.
{
  const t = setup();
  t.streams[0].open();
  t.streams[0].emit('presence', { topic: 't:typing', ...peer('kim', 610) });
  t.fetches[0].resolve({ topic: 't:typing', rev: 620, entries: [peer('kim', 610)] });
  await t.flush();
  assert.equal(t.seen.filter((e) => e.client_id === 'kim').length, 1);
}

// 6. A reset refetches the snapshot.
{
  const t = setup();
  t.streams[0].open();
  t.streams[0].emit('reset', {});
  assert.equal(t.fetches.length, 2);
}

console.log('presence-order: 6 scenarios passed');
