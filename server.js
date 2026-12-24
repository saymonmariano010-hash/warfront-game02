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
const OWNER_KEY = process.env.OWNER_KEY || '';
if (OWNER_KEY.length < 8) { console.error('Defina OWNER_KEY (8+ caracteres).'); process.exit(1); }
const UP_URL = process.env.UPSTASH_REDIS_REST_URL, UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const DB_FILE = path.join(__dirname, 'data', 'db-v2.json');

const MIN_PLAYERS = parseInt(process.env.MIN_PLAYERS || '2', 10);
const MAX_PLAYERS = parseInt(process.env.MAX_PLAYERS || '8', 10);
// Enquanto a fila não atinge o mínimo, espera até QUEUE_WINDOW_MS por mais gente.
// Assim que atinge o mínimo, dá só uma folga curta (GRACE_MS) pra mais alguém entrar
// e já começa — o cliente também cai sozinho com bots depois de ~7s (AUTO_SOLO_MS lá).
const QUEUE_WINDOW_MS = parseInt(process.env.QUEUE_WINDOW_MS || '12000', 10);
const GRACE_MS = parseInt(process.env.GRACE_MS || '4000', 10);
const COUNTDOWN_MS = 5000;

/* ---------- persistência simples em arquivo JSON ---------- */
async function redis(cmd) {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOKEN }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (!r.ok || j.error) throw new Error(j.error || r.status); return j.result;
}
let db = { users: {}, grants: [], seq: 2 }; // 000001 é reservado ao DONO
async function loadDB() {
  if (UP_URL) { const v = await redis(['GET', 'warfront:v2']); if (v) db = JSON.parse(v); return; } // erro aqui derruba o servidor: nunca começa vazio por engano
  console.warn('SEM BANCO EXTERNO: as contas podem se perder ao reiniciar.');
  if (fs.existsSync(DB_FILE)) db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
}
let saveTimer = null, chain = Promise.resolve();
function saveDB() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    const data = JSON.stringify(db);
    if (UP_URL) chain = chain.then(() => redis(['SET', 'warfront:v2', data])).catch(e => console.error('Falha ao salvar', e.message));
    else { fs.mkdirSync(path.dirname(DB_FILE), { recursive: true }); fs.writeFileSync(DB_FILE, data); }
  }, 300);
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

/* ---------- contas automáticas ---------- */
const OWNER_ID = '000001';
const clients = new Map(); // id -> socket da conta
const sha = x => crypto.createHash('sha256').update(x).digest('hex');
function newCode(u) { const c = crypto.randomBytes(8).toString('hex').toUpperCase(); u.code = sha(c); return c; }
function login(ws, id, code) {
  const u = db.users[id];
  if (u.banned) return fail(ws, 'Conta banida pelo DONO.');
  ws._email = id; clients.set(id, ws); saveDB();
  send(ws, { t: 'auth_ok', email: id, owner: id === OWNER_ID, code: code && id + '-' + code, token: u.token, save: u.save, savedAt: u.savedAt, now: Date.now() });
  if (u.gifts.length) send(ws, { t: 'gifts', list: u.gifts });
  send(ws, livePayload());
}
const fail = (ws, msg, silent) => send(ws, { t: 'auth_err', msg, silent });
function handleAuth(ws, m) {
  if (ws._email) return;
  if (m.mode === 'auto') {
    const id = String(db.seq++).padStart(6, '0');
    const u = db.users[id] = { token: newToken(), save: null, savedAt: 0, gifts: [] };
    return login(ws, id, newCode(u));
  }
  if (Date.now() - (ws._try || 0) < 2000) return fail(ws, 'Aguarde um instante.');
  ws._try = Date.now();
  if (m.mode === 'owner') {
    if (String(m.key) !== OWNER_KEY) return fail(ws, 'Chave de DONO incorreta.');
    const u = db.users[OWNER_ID] = db.users[OWNER_ID] || { save: null, savedAt: 0, gifts: [] };
    u.token = newToken(); return login(ws, OWNER_ID, newCode(u));
  }
  const [id, code] = String(m.code || '').trim().toUpperCase().split('-');
  const u = db.users[id];
  if (!u || u.code !== sha(code || '')) return fail(ws, 'Código de recuperação inválido.');
  u.token = newToken(); login(ws, id);
}
function handleResume(ws, m) {
  const e = Object.entries(db.users).find(([, u]) => u.token === String(m.token || ''));
  if (!e) return fail(ws, '', true);
  login(ws, e[0]);
}
function handleSave(ws, m) {
  const u = db.users[ws._email]; if (!u || !m.data) return;
  u.save = m.data; u.savedAt = Date.now(); saveDB();
}
// DONO envia moedas, diamantes e itens; fica pendente até o jogador receber
function handleGive(ws, m) {
  if (ws._email !== OWNER_ID) return;
  const id = String(m.id || '').padStart(6, '0'), u = db.users[id];
  if (!u) return send(ws, { t: 'gave', msg: 'ID não encontrado.' });
  const num = v => Math.max(-1e9, Math.min(1e9, parseInt(v, 10) || 0));
  u.gifts.push({ n: newId(), c: num(m.c), g: num(m.g), items: (Array.isArray(m.items) ? m.items : []).slice(0, 50).map(String) });
  saveDB(); if (clients.has(id)) send(clients.get(id), { t: 'gifts', list: u.gifts });
  send(ws, { t: 'gave', msg: 'Enviado para ' + id });
}
function giftOk(ws, m) {
  const u = db.users[ws._email]; if (!u) return;
  u.gifts = u.gifts.filter(x => !(m.ns || []).includes(x.n)); saveDB();
}

/* ---------- avisos, eventos, códigos, jogadores e banimento ---------- */
const int = (v, max) => Math.max(0, Math.min(max, parseInt(v, 10) || 0));
const txt = (v, n) => String(v || '').trim().slice(0, n);
function livePayload() {
  const ev = db.event && db.event.until > Date.now() ? db.event : null;
  return { t: 'live', notice: db.notice || null, event: ev, now: Date.now() };
}
function broadcastLive() { for (const c of wss.clients) send(c, livePayload()); }
function ownerCmd(ws, m) {
  if (ws._email !== OWNER_ID) return;
  const ok = msg => send(ws, { t: 'gave', msg });
  if (m.t === 'adm_notice') {
    const text = txt(m.text, 200);
    db.notice = text ? { id: newId(), text } : null;
    saveDB(); broadcastLive(); return ok(text ? 'Aviso publicado' : 'Aviso apagado');
  }
  if (m.t === 'adm_event') {
    const title = txt(m.title, 60), hours = int(m.hours, 720);
    db.event = title && hours ? { id: newId(), title, mult: Math.max(1, int(m.mult, 5)), c: int(m.c, 1e6), g: int(m.g, 1e5), until: Date.now() + hours * 3600000 } : null;
    saveDB(); broadcastLive(); return ok(db.event ? 'Evento ligado' : 'Evento desligado');
  }
  if (m.t === 'adm_code') {
    const code = txt(m.code, 20).toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (code.length < 4) return ok('O código precisa de 4 letras ou números');
    db.codes = db.codes || {};
    if (db.codes[code]) return ok('Esse código já existe');
    db.codes[code] = { c: int(m.c, 1e6), g: int(m.g, 1e5), items: (Array.isArray(m.items) ? m.items : []).slice(0, 50).map(String), max: int(m.max, 100000) || 100, used: [] };
    saveDB(); return ok('Código criado: ' + code);
  }
  if (m.t === 'adm_ban') {
    const id = String(m.id || '').padStart(6, '0'), u = db.users[id];
    if (!u || id === OWNER_ID) return ok('ID inválido');
    u.banned = !!m.ban; saveDB();
    const c = clients.get(id);
    if (u.banned && c) { send(c, { t: 'banned' }); c._email = null; clients.delete(id); setTimeout(() => c.close(), 500); }
    ok((u.banned ? 'Banido: ' : 'Desbanido: ') + id);
  }
  const list = Object.entries(db.users).map(([id, u]) => ({ id, on: !!clients.get(id) && clients.get(id).readyState === 1, banned: !!u.banned }));
  list.sort((a, b) => (b.on - a.on) || a.id.localeCompare(b.id));
  send(ws, { t: 'adm_list', total: list.length, list: list.slice(0, 200) });
}
function redeem(ws, m) {
  const id = ws._email, u = db.users[id]; if (!u) return;
  const code = txt(m.code, 20).toUpperCase(), k = db.codes && Object.prototype.hasOwnProperty.call(db.codes, code) ? db.codes[code] : null;
  const no = msg => send(ws, { t: 'gave', msg });
  if (!k) return no('Código não existe');
  if (k.used.includes(id)) return no('Você já usou esse código');
  if (k.used.length >= k.max) return no('Código esgotado');
  k.used.push(id);
  u.gifts.push({ n: newId(), c: k.c, g: k.g, items: k.items });
  saveDB(); send(ws, { t: 'gifts', list: u.gifts });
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
      case 'give': handleGive(ws, m); break;
      case 'giftok': giftOk(ws, m); break;
      case 'redeem': redeem(ws, m); break;
      case 'adm_notice': case 'adm_event': case 'adm_code': case 'adm_players': case 'adm_ban': ownerCmd(ws, m); break;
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

loadDB().then(() => server.listen(PORT, () => console.log('WARFRONT server ouvindo na porta ' + PORT))).catch(e => { console.error('Banco indisponível:', e.message); process.exit(1); });
