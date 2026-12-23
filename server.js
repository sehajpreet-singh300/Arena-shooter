'use strict';
// Arena Takkar server: serves the game and relays room traffic. No dependencies, Node 18+.
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = +process.env.PORT || 3000;
const PUB = path.join(__dirname, 'public');
const MAX_PER_ROOM = 16, MAX_BODY = 2048;
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json', '.webmanifest': 'application/manifest+json', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.txt': 'text/plain; charset=utf-8', '.jpg': 'image/jpeg' };
const rooms = new Map(); // name -> { clients: Map(id -> res), pres: Map(id -> object) }
const buckets = new Map(); // id -> { t, n }

const LBF = path.join(__dirname, 'lb.json'), lb = new Map(), lbLast = new Map();
try { const o = JSON.parse(fs.readFileSync(LBF, 'utf8')); for (const k of Object.keys(o)) if (typeof o[k] === 'number') lb.set(k, o[k]); } catch (e) {}
let lbT = null; function lbSave() { if (lbT) return; lbT = setTimeout(() => { lbT = null; try { fs.writeFileSync(LBF, JSON.stringify(Object.fromEntries(lb))); } catch (e) {} }, 3000); }

const sse = (res, ev, data) => { try { res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {} };
function broadcast(r, except, ev, data) { for (const [id, res] of r.clients) if (id !== except) sse(res, ev, data); }
function allow(id) {
  const now = Date.now(), b = buckets.get(id) || { t: now, n: 120 };
  b.n = Math.min(120, b.n + (now - b.t) * 0.08); b.t = now;
  if (b.n < 1) { buckets.set(id, b); return false; }
  b.n -= 1; buckets.set(id, b); return true;
}
function readBody(req, cb) {
  let s = '', over = false;
  req.on('data', c => { s += c; if (s.length > MAX_BODY) { over = true; req.destroy(); } });
  req.on('end', () => { if (over) return cb(null); try { cb(JSON.parse(s || '{}')); } catch (e) { cb(null); } });
}
function clean(p) {
  const o = {};
  if (!p || typeof p !== 'object') return o;
  let n = 0;
  for (const k of Object.keys(p)) {
    if (n++ >= 24 || k.length > 8) break;
    const v = p[k];
    if (typeof v === 'number' && isFinite(v)) o[k] = v;
    else if (typeof v === 'boolean') o[k] = v;
    else if (typeof v === 'string') o[k] = v.slice(0, k === 't' ? 80 : 24);
  }
  return o;
}
function serveStatic(req, res, url) {
  let p = decodeURIComponent(url.pathname); if (p === '/') p = '/index.html';
  const file = path.normalize(path.join(PUB, p));
  if (!file.startsWith(PUB + path.sep)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const ext = path.extname(file);
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream', 'Cache-Control': ext === '.html' || p === '/sw.js' ? 'no-cache' : 'public, max-age=3600' });
    res.end(buf);
  });
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'content-type');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  if (url.pathname === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url.pathname === '/stats') { let online = 0; for (const r of rooms.values()) online += r.clients.size; res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ online, rooms: rooms.size, boardPlayers: lb.size })); }
  if (url.pathname === '/lb') {
    if (req.method === 'GET') { const top = [...lb.entries()].sort((a, b) => b[1] - a[1]).slice(0, 20).map(([n, p]) => ({ n, p })); res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); return res.end(JSON.stringify(top)); }
    if (req.method !== 'POST') { res.writeHead(405); return res.end(); }
    const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim(), now = Date.now();
    if (now - (lbLast.get(ip) || 0) < 15000) { res.writeHead(429); return res.end('slow down'); }
    return readBody(req, body => {
      const n = body && typeof body.n === 'string' ? body.n.replace(/[^A-Za-z0-9 _-]/g, '').trim().slice(0, 14) : '', d = body ? Math.round(+body.d) : NaN;
      if (!n || !isFinite(d) || d < -30 || d > 30) { res.writeHead(400); return res.end('bad'); }
      lbLast.set(ip, now); if (lbLast.size > 5000) lbLast.clear();
      lb.set(n, Math.max(0, (lb.get(n) || 0) + d)); if (lb.size > 2000) { const w = [...lb.entries()].sort((a, b) => a[1] - b[1])[0]; lb.delete(w[0]); }
      lbSave(); res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ p: lb.get(n) }));
    });
  }
  const m = url.pathname.match(/^\/r\/([a-z0-9-]{1,24})\/(stream|pres|emit)$/);
  if (!m) return serveStatic(req, res, url);
  const [, name, action] = m, id = url.searchParams.get('id') || '';
  if (!/^[a-z0-9]{4,16}$/.test(id)) { res.writeHead(400); return res.end('bad id'); }
  let r = rooms.get(name);
  if (action === 'stream') {
    if (!r) { r = { clients: new Map(), pres: new Map() }; rooms.set(name, r); }
    if (!r.clients.has(id) && r.clients.size >= MAX_PER_ROOM) { res.writeHead(503); return res.end('room full'); }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    const old = r.clients.get(id); if (old && old !== res) { try { old.end(); } catch (e) {} }
    r.clients.set(id, res);
    const snap = {}; for (const [k, v] of r.pres) if (k !== id) snap[k] = v;
    sse(res, 'snap', snap);
    req.on('close', () => {
      if (r.clients.get(id) !== res) return;
      r.clients.delete(id); r.pres.delete(id); broadcast(r, id, 'gone', { peer: id });
      if (!r.clients.size) rooms.delete(name);
    });
    return;
  }
  if (req.method !== 'POST') { res.writeHead(405); return res.end(); }
  if (!r || !r.clients.has(id)) { res.writeHead(409); return res.end('not joined'); }
  if (!allow(id)) { res.writeHead(429); return res.end('slow down'); }
  readBody(req, body => {
    if (!body) { res.writeHead(400); return res.end('bad body'); }
    if (action === 'pres') {
      const p = clean(body); r.pres.set(id, p); broadcast(r, id, 'pres', { peer: id, presence: p });
    } else {
      if (typeof body.topic !== 'string' || body.topic.length > 16) { res.writeHead(400); return res.end('bad topic'); }
      broadcast(r, id, 'emit', { peer: id, topic: body.topic, data: clean(body.data) });
    }
    res.writeHead(204); res.end();
  });
});
setInterval(() => { for (const r of rooms.values()) for (const res of r.clients.values()) { try { res.write(':\n\n'); } catch (e) {} } }, 15000).unref();
setInterval(() => { const cut = Date.now() - 60000; for (const [k, b] of buckets) if (b.t < cut) buckets.delete(k); }, 60000).unref();
server.listen(PORT, '0.0.0.0', () => console.log('Arena Takkar chal raha hai: http://localhost:' + PORT));
