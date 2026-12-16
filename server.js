// Yankı Kuyusu sunucusu: oyun sayfasını verir ve parti (arkadaşla oynama) bağlantısını yönetir.
// Hiçbir ek paket gerektirmez, sadece Node.js.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const PAGE = fs.readFileSync(path.join(__dirname, 'index.html'));

const MAX_MSG = 16 * 1024;      // bir mesaj en fazla 16 KB
const MAX_PRESENCE = 1024;      // bir oyuncunun durumu en fazla 1 KB
const MAX_PEERS = 6;            // bir partide en fazla 6 bağlantı
const ROOM_RE = /^[a-z0-9][a-z0-9_.-]{0,47}$/;

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-cache',
      'X-Content-Type-Options': 'nosniff'
    });
    return res.end(PAGE);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Bulunamadı');
});

/* ---------- WebSocket (bağımlılıksız) ---------- */
const rooms = new Map(); // oda adı -> Set(client)
let nextId = 1;

function frame(text) {
  const data = Buffer.from(text);
  const len = data.length;
  let head;
  if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x81;
  return Buffer.concat([head, data]);
}
function sendRaw(c, buf) { if (!c.closed) { try { c.sock.write(buf); } catch (e) { drop(c); } } }
function send(c, obj) { sendRaw(c, frame(JSON.stringify(obj))); }

// Oyuncu kimliği ve durumu partideki diğer oyunculara iletilir
function toOthers(c, obj) {
  const set = rooms.get(c.room);
  if (!set) return;
  const buf = frame(JSON.stringify(obj));
  for (const o of set) if (o !== c) sendRaw(o, buf);
}
function leaveRoom(c) {
  if (!c.room) return;
  const set = rooms.get(c.room);
  if (set) {
    set.delete(c);
    toOthers(c, { t: 'bye', id: c.id });
    if (set.size === 0) rooms.delete(c.room);
  }
  c.room = null;
}
function drop(c) {
  if (c.closed) return;
  c.closed = true;
  leaveRoom(c);
  try { c.sock.destroy(); } catch (e) {}
}

function handle(c, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  // basit hız sınırı: saniyede en fazla 60 mesaj
  const now = Date.now();
  if (now - c.winStart > 1000) { c.winStart = now; c.count = 0; }
  if (++c.count > 60) return;

  if (m.t === 'join') {
    const name = String(m.room || '');
    if (!ROOM_RE.test(name)) return drop(c);
    leaveRoom(c);
    let set = rooms.get(name);
    if (set && set.size >= MAX_PEERS) return send(c, { t: 'full' });
    if (!set) { set = new Set(); rooms.set(name, set); }
    const peers = [...set].map(o => ({ id: o.id, p: o.presence }));
    set.add(c);
    c.room = name;
    c.presence = {};
    send(c, { t: 'hello', id: c.id, peers });
    toOthers(c, { t: 'p', id: c.id, p: {} });
  } else if (m.t === 'p' && c.room) {
    const patch = m.p;
    if (!patch || typeof patch !== 'object' || Array.isArray(patch)) return;
    const next = { ...c.presence }, out = {};
    for (const k of Object.keys(patch)) {
      const v = patch[k];
      // yalnız kısa adlar, sayılar ve kısa yazılar kabul edilir
      if (!/^[a-z]{1,8}$/.test(k)) continue;
      if (!((typeof v === 'number' && isFinite(v)) || (typeof v === 'string' && v.length <= 32))) continue;
      next[k] = out[k] = v;
    }
    if (Buffer.byteLength(JSON.stringify(next)) > MAX_PRESENCE) return;
    c.presence = next;
    toOthers(c, { t: 'p', id: c.id, p: out });
  }
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (req.url.split('?')[0] !== '/ws' || !key || String(req.headers.upgrade).toLowerCase() !== 'websocket') {
    sock.destroy();
    return;
  }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);

  const c = { id: 'p' + (nextId++) + crypto.randomBytes(3).toString('hex'), sock, room: null, presence: {}, closed: false, buf: Buffer.alloc(0), alive: true, winStart: 0, count: 0, parts: [] };

  sock.on('data', chunk => {
    c.buf = Buffer.concat([c.buf, chunk]);
    if (c.buf.length > MAX_MSG * 4) return drop(c);
    while (c.buf.length >= 2) {
      const b0 = c.buf[0], b1 = c.buf[1];
      const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (c.buf.length < 10) return; const big = c.buf.readBigUInt64BE(2); if (big > BigInt(MAX_MSG)) return drop(c); len = Number(big); off = 10; }
      if (len > MAX_MSG || !masked) return drop(c);
      if (c.buf.length < off + 4 + len) return;
      const mask = c.buf.slice(off, off + 4);
      const data = Buffer.from(c.buf.slice(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      c.buf = c.buf.slice(off + 4 + len);

      if (op === 0x8) { try { c.sock.write(Buffer.from([0x88, 0])); } catch (e) {} return drop(c); }
      if (op === 0x9) { const pong = Buffer.concat([Buffer.from([0x8a, data.length]), data]); sendRaw(c, pong); continue; }
      if (op === 0xa) { c.alive = true; continue; }
      if (op === 0x1 || op === 0x0) {
        c.parts.push(data);
        const total = c.parts.reduce((n, p) => n + p.length, 0);
        if (total > MAX_MSG) return drop(c);
        if (fin) { const text = Buffer.concat(c.parts).toString('utf8'); c.parts = []; handle(c, text); }
      }
    }
  });
  sock.on('close', () => drop(c));
  sock.on('error', () => drop(c));
  sock.on('end', () => drop(c));
  clients.add(c);
  sock.on('close', () => clients.delete(c));
});

// Bağlantıyı canlı tut: 25 saniyede bir ping, cevap vermeyeni kapat
const clients = new Set();
setInterval(() => {
  for (const c of clients) {
    if (c.closed) { clients.delete(c); continue; }
    if (!c.alive) { drop(c); clients.delete(c); continue; }
    c.alive = false;
    sendRaw(c, Buffer.from([0x89, 0]));
  }
}, 25000);

server.listen(PORT, () => console.log('Yankı Kuyusu çalışıyor, port ' + PORT));
