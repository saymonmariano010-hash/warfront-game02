/* ============================================================
   WARFRONT SERVER
   Servidor único (login/conta, salvamento na nuvem, salas/multiplayer
   em tempo real, fila/partida sincronizada e painel ADM) que fala o
   mesmo protocolo esperado pelo warfront.html.
   ============================================================ */
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const OWNER_KEY = process.env.OWNER_KEY || 'troque-esta-chave';
const DB_FILE = path.join(__dirname, 'data', 'db.json');

const MIN_PLAYERS = parseInt(process.env.MIN_PLAYERS || '2', 10);
const MAX_PLAYERS = parseInt(process.env.MAX_PLAYERS || '8', 10);
// Enquanto a fila não atinge o mínimo, espera até QUEUE_WINDOW_MS por mais gente.
// Assim que atinge o mínimo, dá só uma folga curta (GRACE_MS) pra mais alguém entrar
// e já começa — o cliente também cai sozinho com bots depois de ~7s (AUTO_SOLO_MS lá).
const QUEUE_WINDOW_MS = parseInt(process.env.QUEUE_WINDOW_MS || '12000', 10);
const GRACE_MS = parseInt(process.env.GRACE_MS || '4000', 10);
const COUNTDOWN_MS = 5000;

/* ---------- persistência simples em arquivo JSON ---------- */
function loadDB() {
  try { return JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); }
  catch (e) { return { users: {}, grants: [] }; }
}
const db = loadDB();
let saveTimer = null;
function saveDB() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    fs.mkdirSync(path.dirname(DB_FILE), { recursive: true });
    fs.writeFileSync(DB_FILE, JSON.stringify(db));
  }, 300);
}

/* ---------- senha (scrypt nativo, sem dependências extras) ---------- */
function hashPass(pass) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(pass, salt, 64).toString('hex');
  return `${salt}:${hash}`;
}
function checkPass(pass, stored) {
  const [salt, hash] = stored.split(':');
  const test = crypto.scryptSync(pass, salt, 64).toString('hex');
  return crypto.timingSafeEqual(Buffer.from(hash, 'hex'), Buffer.from(test, 'hex'));
}
function newToken() { return crypto.randomBytes(24).toString('hex'); }
function newId() { return crypto.randomBytes(6).toString('hex'); }

/* ---------- estado em memória ---------- */
const rooms = new Map();        // room -> Set<ws>
const presence = new Map();     // pid -> {pid,name,status,last,room}
const adminSockets = new Set(); // ws conectados como owner/admin
let queue = [];                 // [{ws, name, eq, email}]
let queueTimer = null;
const matches = new Map();      // matchId -> {players:[ws...], readyCount, total}

function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcastRoom(room, obj, except) {
  const set = rooms.get(room); if (!set) return;
  for (const c of set) if (c !== except) send(c, obj);
}
function roomOf(ws) { return ws._room ? rooms.get(ws._room) : null; }

function touchPresence(ws) {
  if (!ws._pid) return;
  presence.set(ws._pid, {
    pid: ws._pid, name: ws._name || 'Jogador',
    status: ws._mode === 'playing' ? 'playing' : 'lobby',
    last: Date.now(), room: ws._room || ''
  });
  broadcastAdminList();
}
function markOffline(ws) {
  if (!ws._pid) return;
  const p = presence.get(ws._pid);
  presence.set(ws._pid, { pid: ws._pid, name: ws._name || (p && p.name) || 'Jogador', status: 'offline', last: Date.now(), room: '' });
  broadcastAdminList();
}

/* ---------- sala / avatar multiplayer ---------- */
function joinRoom(ws, room, name, pid, eq) {
  leaveRoom(ws);
  if (!rooms.has(room)) rooms.set(room, new Set());
  const set = rooms.get(room);
  if (set.size >= 40) { send(ws, { t: 'full' }); return; }
  ws._id = ws._id || newId();
  ws._room = room; ws._name = name || 'Jogador'; ws._pid = pid || ws._pid; ws._eq = eq;
  const players = [...set].map(c => ({ id: c._id, name: c._name, eq: c._eq }));
  set.add(ws);
  send(ws, { t: 'welcome', id: ws._id, room, players, now: Date.now() });
  broadcastRoom(room, { t: 'join', id: ws._id, name: ws._name, eq: ws._eq }, ws);
  touchPresence(ws);
}
function leaveRoom(ws) {
  if (!ws._room) return;
  const set = rooms.get(ws._room);
  if (set) { set.delete(ws); broadcastRoom(ws._room, { t: 'leave', id: ws._id }, ws); if (!set.size) rooms.delete(ws._room); }
  ws._room = null;
}

/* ---------- fila / partida sincronizada ---------- */
function queueBroadcast() {
  const left = queueTimer ? Math.max(0, QUEUE_WINDOW_MS - (Date.now() - queueStart)) : 0;
  for (const q of queue) send(q.ws, { t: 'q', n: queue.length, max: MAX_PLAYERS, min: MIN_PLAYERS, left });
}
let queueStart = 0;
function scheduleQueueCheck() {
  clearTimeout(queueTimer);
  const wait = queue.length >= MIN_PLAYERS ? GRACE_MS : QUEUE_WINDOW_MS;
  queueStart = Date.now();
  queueTimer = setTimeout(tryStartMatch, wait);
}
function enqueue(ws, name, eq) {
  if (queue.find(q => q.ws === ws)) return;
  queue.push({ ws, name: name || 'Jogador', eq });
  scheduleQueueCheck();
  queueBroadcast();
  if (queue.length >= MAX_PLAYERS) tryStartMatch();
}
function dequeue(ws) {
  queue = queue.filter(q => q.ws !== ws);
  queueBroadcast();
}
function tryStartMatch() {
  clearTimeout(queueTimer); queueTimer = null;
  if (queue.length < MIN_PLAYERS) { queueBroadcast(); return; }
  const group = queue.splice(0, MAX_PLAYERS);
  if (queue.length > 0) scheduleQueueCheck();
  queueBroadcast();
  const matchId = newId();
  const seed = crypto.randomInt(1, 2 ** 31 - 1);
  const startAt = Date.now() + COUNTDOWN_MS;
  matches.set(matchId, { players: group.map(g => g.ws), readyCount: 0, total: group.length, goSent: false });
  group.forEach((g, idx) => {
    g.ws._matchId = matchId;
    send(g.ws, {
      t: 'match', id: matchId, seed, startAt, idx,
      players: group.map(x => ({ name: x.name }))
    });
  });
}
function playerReady(ws) {
  const m = ws._matchId && matches.get(ws._matchId); if (!m) return;
  m.readyCount++;
  m.players.forEach(p => send(p, { t: 'ready', n: m.readyCount, total: m.total }));
  if (m.readyCount >= m.total && !m.goSent) {
    m.goSent = true;
    const at = Date.now() + 1200;
    m.players.forEach(p => send(p, { t: 'go', at }));
    setTimeout(() => matches.delete(ws._matchId), 15000);
  }
}

/* ---------- contas / login ---------- */
function handleAuth(ws, m) {
  const email = String(m.email || '').trim().toLowerCase();
  const pass = String(m.pass || '');
  if (!email || !pass) return send(ws, { t: 'auth_err', msg: 'Preencha e-mail e senha.' });
  if (m.mode === 'register') {
    if (db.users[email]) return send(ws, { t: 'auth_err', msg: 'Já existe uma conta com esse e-mail.' });
    db.users[email] = { pass: hashPass(pass), token: newToken(), save: null, savedAt: 0 };
    saveDB();
  } else {
    const u = db.users[email];
    if (!u || !checkPass(pass, u.pass)) return send(ws, { t: 'auth_err', msg: 'E-mail ou senha incorretos.' });
  }
  const u = db.users[email];
  u.token = newToken(); saveDB();
  ws._email = email;
  send(ws, { t: 'auth_ok', email, token: u.token, save: u.save, savedAt: u.savedAt, now: Date.now() });
}
function handleResume(ws, m) {
  const token = String(m.token || '');
  const entry = Object.entries(db.users).find(([, u]) => u.token === token);
  if (!entry) return send(ws, { t: 'auth_err', msg: '', silent: true });
  const [email, u] = entry;
  ws._email = email;
  send(ws, { t: 'auth_ok', email, token: u.token, save: u.save, savedAt: u.savedAt, now: Date.now() });
}
function handleSave(ws, m) {
  if (!ws._email || !db.users[ws._email]) return;
  db.users[ws._email].save = m.data;
  db.users[ws._email].savedAt = Date.now();
  saveDB();
}

/* ---------- painel ADM ---------- */
function roleFor(key) {
  if (key === OWNER_KEY) return { role: 'owner' };
  const g = db.grants.find(x => x.token === key);
  return g ? { role: 'admin', gid: g.gid } : null;
}
function adminListPayload() {
  return {
    t: 'list',
    players: [...presence.values()],
    grants: db.grants.map(g => ({ gid: g.gid, label: g.label })),
    now: Date.now()
  };
}
function broadcastAdminList() { for (const s of adminSockets) send(s, adminListPayload()); }

/* ---------- WebSocket principal ---------- */
const server = http.createServer((req, res) => { res.writeHead(200); res.end('WARFRONT server ok'); });
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws._alive = true;
  ws.on('pong', () => { ws._alive = true; });

  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    switch (m.t) {
      case 'hello':
        ws._pid = String(m.pid || ''); ws._name = m.name || 'Jogador'; ws._mode = m.mode;
        touchPresence(ws); break;
      case 'sync':
        ws._pid = ws._pid || String(m.pid || ''); ws._name = m.name || ws._name; ws._mode = m.mode;
        touchPresence(ws); break;
      case 'join':
        joinRoom(ws, String(m.room || 'GERAL').toUpperCase(), m.name, String(m.pid || ''), m.eq); break;
      case 'st': {
        const r = roomOf(ws); if (!r) break;
        broadcastRoom(ws._room, { t: 'st', id: ws._id, x: m.x, y: m.y, z: m.z, r: m.r, v: m.v, c: m.c, hp: m.hp }, ws);
        break;
      }
      case 'ray':
        broadcastRoom(ws._room, { t: 'ray', a: m.a, b: m.b }, ws); break;
      case 'hit': {
        const set = roomOf(ws); if (!set) break;
        for (const c of set) if (c._id === m.to) send(c, { t: 'dmg', d: m.d, from: ws._id, fromName: ws._name, hs: m.hs });
        break;
      }
      case 'dead':
        broadcastRoom(ws._room, { t: 'dead', id: ws._id, by: m.by, byName: m.byName }, ws); break;
      case 'auth': handleAuth(ws, m); break;
      case 'resume': handleResume(ws, m); break;
      case 'save': handleSave(ws, m); break;
      case 'queue': enqueue(ws, m.name, m.eq); break;
      case 'unqueue': dequeue(ws); break;
      case 'ready': playerReady(ws); break;
      case 'admin': {
        const r = roleFor(String(m.key || ''));
        if (!r) { send(ws, { t: 'adminno' }); break; }
        ws._adminGid = r.gid || null;
        adminSockets.add(ws);
        send(ws, { ...adminListPayload(), role: r.role });
        break;
      }
      case 'grant': {
        if (!adminSockets.has(ws)) break;
        const r = roleFor(ws._adminGid ? db.grants.find(g => g.gid === ws._adminGid)?.token : OWNER_KEY);
        // só o dono (sem gid) pode gerar código
        if (ws._adminGid) break;
        const gid = newId(), token = newToken(), label = String(m.label || 'ADM').slice(0, 40) || 'ADM';
        db.grants.push({ gid, label, token }); saveDB();
        send(ws, { t: 'granted', label, token });
        broadcastAdminList();
        break;
      }
      case 'revoke': {
        if (!adminSockets.has(ws) || ws._adminGid) break; // só dono revoga
        const before = db.grants.length;
        db.grants = db.grants.filter(g => g.gid !== m.gid);
        if (db.grants.length !== before) {
          saveDB();
          for (const s of adminSockets) if (s._adminGid === m.gid) { send(s, { t: 'revoked' }); adminSockets.delete(s); }
          broadcastAdminList();
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    leaveRoom(ws);
    markOffline(ws);
    adminSockets.delete(ws);
    dequeue(ws);
  });
});

/* ping/pong para derrubar conexões mortas (hosts grátis costumam dormir) */
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws._alive) { ws.terminate(); continue; }
    ws._alive = false; ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('WARFRONT server ouvindo na porta ' + PORT));
