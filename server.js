// Scholar's Mate — site server. Zero dependencies (Node >= 18).
// Serves the game + WebSocket signaling for WebRTC co-op room codes.
// Signaling only: gameplay traffic flows peer-to-peer, never through here.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const ROOM_TTL_MS = 30 * 60 * 1000;      // idle room expiry
const MAX_MSG_BYTES = 64 * 1024;         // signaling payloads are small
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // no 0/O/1/I/L

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png',
  '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.woff2': 'font/woff2' };

// ---------- rooms ----------
const rooms = new Map(); // code -> {host, guest, seed, hostName, created, touched}
function newCode() {
  let c;
  do { c = Array.from(crypto.randomBytes(6), b => CODE_ALPHABET[b % CODE_ALPHABET.length]).join(''); }
  while (rooms.has(c));
  return c;
}
setInterval(() => {
  const now = Date.now();
  for (const [code, r] of rooms) if (now - r.touched > ROOM_TTL_MS) {
    send(r.host, { type: 'room-expired' }); send(r.guest, { type: 'room-expired' });
    rooms.delete(code);
  }
}, 60 * 1000).unref();

// ---------- rate limits (per IP) ----------
const buckets = new Map();
function allow(ip, key, limit, windowMs) {
  const now = Date.now(), id = ip + ':' + key;
  let b = buckets.get(id);
  if (!b || now > b.reset) { b = { n: 0, reset: now + windowMs }; buckets.set(id, b); }
  return ++b.n <= limit;
}
setInterval(() => { const now = Date.now();
  for (const [k, b] of buckets) if (now > b.reset) buckets.delete(k); }, 5 * 60 * 1000).unref();

// ---------- http ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptime: process.uptime() }));
  }
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, '');
  const full = path.join(PUBLIC, file);
  if (!full.startsWith(PUBLIC)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream',
      'Cache-Control': file.endsWith('.html') ? 'no-store, no-cache, must-revalidate' : 'public, max-age=3600' });
    res.end(data);
  });
});

// ---------- websocket (RFC 6455, server side, text frames) ----------
function acceptKey(key) {
  return crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
}
function frame(opcode, payload) {
  const len = payload.length; let head;
  if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x80 | opcode;
  return Buffer.concat([head, payload]);
}
function send(conn, obj) {
  if (conn && !conn.socket.destroyed) conn.socket.write(frame(1, Buffer.from(JSON.stringify(obj))));
}

server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/signal' || !req.headers['sec-websocket-key']) return socket.destroy();
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${acceptKey(req.headers['sec-websocket-key'])}\r\n\r\n`);
  const conn = { socket, ip: req.headers['x-forwarded-for']?.split(',')[0].trim() || socket.remoteAddress,
    room: null, role: null, buf: Buffer.alloc(0), frag: [] };
  socket.on('data', chunk => { conn.buf = Buffer.concat([conn.buf, chunk]); drain(conn); });
  socket.on('close', () => leave(conn));
  socket.on('error', () => leave(conn));
});

function drain(conn) {
  for (;;) {
    const b = conn.buf;
    if (b.length < 2) return;
    const fin = b[0] & 0x80, opcode = b[0] & 0x0f, masked = b[1] & 0x80;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_MSG_BYTES) return conn.socket.destroy();
    const maskLen = masked ? 4 : 0;
    if (b.length < off + maskLen + len) return;
    let payload = b.subarray(off + maskLen, off + maskLen + len);
    if (masked) { const m = b.subarray(off, off + 4);
      payload = Buffer.from(payload.map((v, i) => v ^ m[i & 3])); }
    conn.buf = b.subarray(off + maskLen + len);
    if (opcode === 8) return conn.socket.end(frame(8, Buffer.alloc(0)));
    if (opcode === 9) { conn.socket.write(frame(10, payload)); continue; }
    if (opcode === 10) continue;
    conn.frag.push(payload);
    if (fin) { const msg = Buffer.concat(conn.frag).toString('utf8'); conn.frag = []; onMessage(conn, msg); }
  }
}

function leave(conn) {
  if (!conn.room) return;
  const room = rooms.get(conn.room);
  conn.room = null;
  if (!room) return;
  const other = conn.role === 'host' ? room.guest : room.host;
  send(other, { type: 'peer-left', role: conn.role });
  if (conn.role === 'host') rooms.delete(room.code);       // host gone = room gone
  else { room.guest = null; room.touched = Date.now(); }   // guest slot reopens
}

const cleanName = s => String(s || '').replace(/[^\p{L}\p{N} '\-]/gu, '').trim().slice(0, 16);
const cleanSeed = s => String(s || '').replace(/[^A-Za-z0-9\-]/g, '').slice(0, 32);

function onMessage(conn, raw) {
  if (!allow(conn.ip, 'msg', 120, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
  let m; try { m = JSON.parse(raw); } catch { return send(conn, { type: 'error', error: 'bad-json' }); }

  if (m.type === 'create') {
    if (!allow(conn.ip, 'create', 10, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
    leave(conn);
    const code = newCode();
    rooms.set(code, { code, host: conn, guest: null, seed: cleanSeed(m.seed),
      hostName: cleanName(m.name), created: Date.now(), touched: Date.now() });
    conn.room = code; conn.role = 'host';
    return send(conn, { type: 'created', code, seed: rooms.get(code).seed });
  }
  if (m.type === 'join') {
    if (!allow(conn.ip, 'join', 20, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
    const code = String(m.code || '').toUpperCase().trim();
    const room = rooms.get(code);
    if (!room) return send(conn, { type: 'error', error: 'room-not-found' });
    if (room.guest) return send(conn, { type: 'error', error: 'room-full' });
    leave(conn);
    room.guest = conn; room.touched = Date.now();
    conn.room = code; conn.role = 'guest';
    send(conn, { type: 'joined', code, seed: room.seed, hostName: room.hostName });
    return send(room.host, { type: 'guest-joined', guestName: cleanName(m.name) });
  }
  if (['offer', 'answer', 'ice'].includes(m.type)) {
    const room = rooms.get(conn.room);
    if (!room) return send(conn, { type: 'error', error: 'not-in-room' });
    room.touched = Date.now();
    const other = conn.role === 'host' ? room.guest : room.host;
    if (!other) return send(conn, { type: 'error', error: 'peer-not-connected' });
    return send(other, { type: m.type, data: m.data });   // opaque WebRTC payload relay
  }
  if (m.type === 'ping') return send(conn, { type: 'pong' });
  send(conn, { type: 'error', error: 'unknown-type' });
}

server.listen(PORT, () => console.log(`Scholar's Mate site on :${PORT}`));
