const http = require('http');
const { WebSocketServer } = require('ws');
const fs = require('fs'), path = require('path');
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url.startsWith('/?') || req.url === '/index.html') {
    const f = fs.readdirSync(__dirname).find(n => n.toLowerCase().endsWith('.html'));
    if (!f) { res.writeHead(500); return res.end('game html missing'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    return fs.createReadStream(path.join(__dirname, f)).pipe(res);
  }
  res.writeHead(404); res.end('not found');
});
const wss = new WebSocketServer({ server, path: '/ws' });
const rooms = new Map();
const A = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const both = (r, o) => { send(r.host, o); send(r.guest, o); };
const newCode = () => { let c; do { c = ''; for (let i = 0; i < 4; i++) c += A[Math.floor(Math.random() * A.length)]; } while (rooms.has(c)); return c; };
function progress(r) {
  both(r, { type: 'setup-progress', game: r.game, map: r.map, config: r.config,
    hostMeta: r.hostMeta, guestMeta: r.guestMeta, hostReady: r.hostReady, guestReady: r.guestReady });
}
function leave(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  if (ws.role === 'host') { send(r.guest, { type: 'host-left' }); if (r.guest) r.guest.room = null; rooms.delete(r.code); }
  else if (r.guest === ws) { r.guest = null; r.guestReady = false; r.guestMeta = null; send(r.host, { type: 'peer-left' }); }
}
wss.on('connection', ws => {
  ws.isAlive = true; ws.on('pong', () => ws.isAlive = true);
  ws.on('message', raw => {
    if (raw.length > 65536) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.type === 'create') {
      leave(ws); const code = newCode();
      const r = { code, host: ws, guest: null, game: null, map: m.map | 0, config: {}, hostMeta: m.meta || null,
        guestMeta: null, hostReady: false, guestReady: false, started: false };
      rooms.set(code, r); ws.room = r; ws.role = 'host';
      return send(ws, { type: 'created', code, game: null, config: {}, map: r.map, hostSetupReady: false, guestSetupReady: false });
    }
    if (m.type === 'join') {
      const code = String(m.code || '').toUpperCase(), r = rooms.get(code);
      if (!r) return send(ws, { type: 'error', message: 'Room ' + code + ' not found.' });
      if (r.guest) return send(ws, { type: 'error', message: 'Room is full.' });
      r.guest = ws; ws.room = r; ws.role = 'guest'; r.guestMeta = m.meta || null; r.guestReady = false;
      send(ws, { type: 'joined', code, game: r.game, config: r.config, map: r.map, meta: r.hostMeta,
        hostSetupReady: r.hostReady, guestSetupReady: false, started: r.started });
      return send(r.host, { type: 'peer-joined', meta: m.meta || null });
    }
    if (m.type === 'leave') return leave(ws);
    const r = ws.room; if (!r) return;
    const host = ws.role === 'host';
    if (m.type === 'ready' && !host) { send(ws, { type: 'ready' }); return send(r.host, { type: 'peer-ready' }); }
    if (m.type === 'select-mode' && host) {
      r.game = m.game || null; r.map = m.map | 0; r.config = m.config || {};
      r.hostReady = false; r.guestReady = false; r.started = false;
      return both(r, { type: 'mode-selected', game: r.game, map: r.map, config: r.config });
    }
    if (m.type === 'update-config' && host) {
      if (m.game) r.game = m.game; r.config = m.config || r.config;
      return progress(r);
    }
    if (m.type === 'setup-editing') {
      if (host) r.hostReady = false; else r.guestReady = false;
      return progress(r);
    }
    if (m.type === 'setup-ready') {
      if (host) { r.hostMeta = m.meta || r.hostMeta; r.hostReady = true; if (m.map !== undefined) r.map = m.map | 0; }
      else { r.guestMeta = m.meta || r.guestMeta; r.guestReady = true; }
      return progress(r);
    }
    if (m.type === 'start' && host) r.started = true;
    send(host ? r.guest : r.host, m);
  });
  ws.on('close', () => leave(ws));
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 30000);
server.listen(process.env.PORT || 8000);
