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
const newCode = () => { let c; do { c = ''; for (let i = 0; i < 4; i++) c += A[Math.floor(Math.random() * A.length)]; } while (rooms.has(c)); return c; };
function leave(ws) {
  const r = ws.room; if (!r) return; ws.room = null;
  if (ws.role === 'host') { send(r.guest, { type: 'host-left' }); if (r.guest) r.guest.room = null; rooms.delete(r.code); }
  else if (r.guest === ws) { r.guest = null; send(r.host, { type: 'peer-left' }); }
}
wss.on('connection', ws => {
  ws.isAlive = true; ws.on('pong', () => ws.isAlive = true);
  ws.on('message', raw => {
    if (raw.length > 65536) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.type === 'create') {
      leave(ws); const code = newCode();
      const r = { code, host: ws, guest: null, map: m.map | 0, meta: m.meta || null };
      rooms.set(code, r); ws.room = r; ws.role = 'host';
      return send(ws, { type: 'created', code, map: r.map });
    }
    if (m.type === 'join') {
      const code = String(m.code || '').toUpperCase(), r = rooms.get(code);
      if (!r) return send(ws, { type: 'error', message: 'Room ' + code + ' not found.' });
      if (r.guest) return send(ws, { type: 'error', message: 'Room is full.' });
      r.guest = ws; ws.room = r; ws.role = 'guest';
      send(ws, { type: 'joined', code, map: r.map, meta: r.meta });
      return send(r.host, { type: 'peer-joined', meta: m.meta || null });
    }
    if (m.type === 'leave') return leave(ws);
    const r = ws.room; if (!r) return;
    if (m.type === 'ready' && ws.role === 'guest') { send(ws, { type: 'ready' }); return send(r.host, { type: 'peer-ready' }); }
    send(ws.role === 'host' ? r.guest : r.host, m);
  });
  ws.on('close', () => leave(ws));
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); }), 30000);
server.listen(process.env.PORT || 8000);
