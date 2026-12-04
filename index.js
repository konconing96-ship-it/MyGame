/* Metik server: подбор игроков и комнаты для боёв (Cloudflare Workers + Durable Objects).
   Сервер только передаёт сообщения между игроками, поэтому ему хватает бесплатного тарифа. */

const MODES = { duel: 2, '2v2': 4, '3v3': 6, '4v4': 8, ffa: 10, duo: 10, trio: 10, ko: 10 }; /* режим -> сколько игроков нужно */
const WAIT_MS = 25000;                /* если полная комната не набралась, через столько мс начинаем с теми, кто есть (минимум 2) */
const MAX_MSG = 2048;                 /* максимальный размер сообщения в комнате */
const MAX_RATE = 60;                  /* максимум сообщений в секунду от одного игрока */

function clean(s, n) {
  return String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').slice(0, n || 16);
}
function originOk(req, env) {
  const list = String(env.ORIGINS || '').split(',').map((x) => x.trim()).filter(Boolean);
  if (!list.length) return true;
  return list.includes(req.headers.get('Origin') || '');
}
function wsPair() {
  const p = new WebSocketPair();
  return [p[0], p[1]];
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const p = url.pathname.split('/').filter(Boolean);
    if (!p.length) return new Response('Metik server OK');
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Expected websocket', { status: 426 });
    if (!originOk(req, env)) return new Response('Forbidden', { status: 403 });
    if (p[0] === 'mm' && MODES[p[1]]) {
      return env.MM.get(env.MM.idFromName(p[1])).fetch(req);
    }
    if (p[0] === 'room' && /^[a-z0-9]{6,16}$/i.test(p[1] || '')) {
      return env.ROOM.get(env.ROOM.idFromName(p[1])).fetch(req);
    }
    return new Response('Not found', { status: 404 });
  },
};

/* ---------- Подбор соперника ---------- */
export class Matchmaker {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }
  async fetch(req) {
    const u = new URL(req.url);
    const mode = u.pathname.split('/')[2];
    const need = MODES[mode] || 2;
    const [client, server] = wsPair();
    this.state.acceptWebSocket(server);
    server.serializeAttachment({
      nick: clean(u.searchParams.get('nick')) || 'Игрок',
      fi: Math.max(0, parseInt(u.searchParams.get('fi'), 10) || 0),
      need,
      q: 0,
      t: Date.now(),
    });
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > 256) return;
    let m;
    try { m = JSON.parse(msg); } catch (e) { return; }
    const a = ws.deserializeAttachment() || {};
    if (m.t === 'q') {
      a.q = 1;
      a.t = Date.now();
      ws.serializeAttachment(a);
      ws.send(JSON.stringify({ t: 'w', n: this.waiting().length, need: a.need }));
      this.pair(false);
      if (this.waiting().length && (await this.state.storage.getAlarm()) == null) {
        await this.state.storage.setAlarm(Date.now() + WAIT_MS);
      }
    } else if (m.t === 'x') {
      a.q = 0;
      ws.serializeAttachment(a);
    } else if (m.t === 'p') {
      ws.send(JSON.stringify({ t: 'o', c: m.c }));
    }
  }
  waiting() {
    return this.state.getWebSockets()
      .filter((w) => { const a = w.deserializeAttachment(); return a && a.q === 1 && w.readyState === 1; })
      .sort((x, y) => x.deserializeAttachment().t - y.deserializeAttachment().t);
  }
  async alarm() {
    this.pair(true);
    if (this.waiting().length) await this.state.storage.setAlarm(Date.now() + WAIT_MS);
  }
  pair(force) {
    const w = this.waiting();
    const need = (w[0] && w[0].deserializeAttachment().need) || 2;
    while (w.length >= need || (force && w.length >= 2)) {
      const g = w.splice(0, Math.min(need, w.length));
      const room = crypto.randomUUID().replace(/-/g, '').slice(0, 10);
      const players = g.map((s, i) => { const a = s.deserializeAttachment(); return { slot: i, nick: a.nick, fi: a.fi }; });
      g.forEach((s, i) => {
        const a = s.deserializeAttachment();
        a.q = 0;
        s.serializeAttachment(a);
        try { s.send(JSON.stringify({ t: 'm', room, slot: i, n: g.length, need, players })); } catch (e) {}
      });
    }
  }
  async webSocketClose(ws) { try { ws.close(1000); } catch (e) {} }
  async webSocketError() {}
}

/* ---------- Комната боя ---------- */
export class Room {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.rate = new WeakMap();
  }
  async fetch(req) {
    const u = new URL(req.url);
    const n = Math.min(10, Math.max(2, parseInt(u.searchParams.get('n'), 10) || 2));
    const slot = parseInt(u.searchParams.get('slot'), 10);
    const socks = this.state.getWebSockets();
    if (socks.length >= n) return new Response('Room full', { status: 403 });
    if (!(slot >= 0 && slot < n) || socks.some((w) => (w.deserializeAttachment() || {}).slot === slot)) {
      return new Response('Bad slot', { status: 400 });
    }
    const [client, server] = wsPair();
    this.state.acceptWebSocket(server);
    server.serializeAttachment({
      slot, n, ready: 0,
      nick: clean(u.searchParams.get('nick')) || 'Игрок',
      fi: Math.max(0, parseInt(u.searchParams.get('fi'), 10) || 0),
    });
    return new Response(null, { status: 101, webSocket: client });
  }
  roster() {
    return this.state.getWebSockets().map((w) => {
      const a = w.deserializeAttachment() || {};
      return { slot: a.slot, nick: a.nick, fi: a.fi };
    });
  }
  bc(from, m) {
    const s = JSON.stringify(m);
    for (const w of this.state.getWebSockets()) {
      if (w !== from && w.readyState === 1) { try { w.send(s); } catch (e) {} }
    }
  }
  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > MAX_MSG) return;
    const now = Date.now();
    let r = this.rate.get(ws);
    if (!r || now - r.t > 1000) { r = { t: now, c: 0 }; this.rate.set(ws, r); }
    if (++r.c > MAX_RATE) return;
    let m;
    try { m = JSON.parse(msg); } catch (e) { return; }
    const a = ws.deserializeAttachment() || {};
    if (m.t === 'p') { ws.send(JSON.stringify({ t: 'o', c: m.c })); return; }
    if (m.t === 'r') {
      a.ready = 1;
      ws.serializeAttachment(a);
      const all = this.state.getWebSockets();
      if (all.length >= a.n && all.every((w) => (w.deserializeAttachment() || {}).ready)) {
        const go = JSON.stringify({ t: 'g', at: Date.now() + 1500, players: this.roster() });
        all.forEach((w) => { try { w.send(go); } catch (e) {} });
      }
      return;
    }
    m.s = a.slot;
    this.bc(ws, m);
  }
  async webSocketClose(ws) {
    const a = ws.deserializeAttachment() || {};
    try { ws.close(1000); } catch (e) {}
    this.bc(ws, { t: 'l', s: a.slot });
  }
  async webSocketError() {}
}
