// Lume — servidor leve, sem dependências. Rode com: node server.js
// Faz: cadastro/login, perfis, amigos, grupos, chat com arquivos, presença online e sinalização de chamadas WebRTC.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(process.env.DATA_DIR || __dirname, 'data.json');
const PUBLIC = path.join(__dirname, 'public');

// ---------- armazenamento ----------
// Com UPSTASH_REDIS_REST_URL e UPSTASH_REDIS_REST_TOKEN definidos, tudo é guardado
// no Upstash (grátis) e sobrevive a reinícios da hospedagem. Sem eles, usa data.json.
const REMOTE_URL = process.env.UPSTASH_REDIS_REST_URL;
const REMOTE_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const USE_REMOTE = Boolean(REMOTE_URL && REMOTE_TOKEN);
let db = { users: {}, sessions: {}, chats: {}, files: {}, groups: {} };

async function remote(cmd) {
  const r = await fetch(REMOTE_URL, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REMOTE_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.error) throw new Error(j.error || 'HTTP ' + r.status);
  return j.result;
}
async function load() {
  if (USE_REMOTE) {
    // se falhar, o servidor não sobe: assim nunca começa vazio e apaga os dados guardados
    const v = await remote(['GET', 'lume:db']);
    if (v) db = JSON.parse(v);
    console.log('Dados guardados no Upstash');
  } else {
    try { db = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch (_) {}
    console.log('Dados guardados em ' + DATA_FILE + (process.env.RENDER ? ' (ATENÇÃO: somem quando a hospedagem grátis reinicia)' : ''));
  }
  db.users ||= {}; db.sessions ||= {}; db.chats ||= {}; db.files ||= {}; db.groups ||= {};
}
let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    if (USE_REMOTE) {
      remote(['SET', 'lume:db', JSON.stringify(db)]).catch((e) => console.error('Falha ao salvar no Upstash:', e.message));
      return;
    }
    fs.writeFile(DATA_FILE + '.tmp', JSON.stringify(db), (e) => {
      if (!e) fs.rename(DATA_FILE + '.tmp', DATA_FILE, () => {});
    });
  }, 200);
}

// ---------- utilidades ----------
const NAME_RE = /^[a-z0-9_]{3,20}$/;
const clients = new Map(); // usuário -> Set de respostas SSE

const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
function json(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > 64 * 1024) { reject(new Error('grande')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString() || '{}')); }
      catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}
function readRaw(req, max) {
  return new Promise((resolve, reject) => {
    let size = 0, over = false; const ch = [];
    req.on('data', (c) => { size += c.length; if (size > max) { over = true; return; } ch.push(c); });
    req.on('end', () => (over ? reject(new Error('grande')) : resolve(Buffer.concat(ch))));
    req.on('error', reject);
  });
}
function authUser(req, url) {
  const h = req.headers.authorization || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : url.searchParams.get('token');
  const s = token && db.sessions[token];
  return s && db.users[s] ? s : null;
}
const isOnline = (u) => clients.has(u) && clients.get(u).size > 0;
const clean = (s, max) => String(s || '').replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max);

// ---------- perfis ----------
function pubProfile(n) {
  const p = (db.users[n] && db.users[n].profile) || {};
  return { dn: p.dn || '', bio: p.bio || '', av: p.av || null, bn: p.bn || null, hue: Number.isFinite(p.hue) ? p.hue : null };
}

// ---------- chat, grupos e arquivos ----------
const MAX_MB = Number(process.env.MAX_FILE_MB) || 10;
const MAX_FILE = MAX_MB * 1024 * 1024;
const MAX_PROFILE_IMG = 2 * 1024 * 1024;
const REMOTE_BLOB_MAX = 600 * 1024; // arquivos até esse tamanho também ficam no Upstash e sobrevivem a reinícios
const UPLOADS = path.join(process.env.DATA_DIR || __dirname, 'uploads');
fs.mkdirSync(UPLOADS, { recursive: true });

// Uma conversa é identificada por "cid": o nome do amigo (conversa a dois) ou "g:<id>" (grupo).
const isGroup = (cid) => cid.startsWith('g:');
const groupOf = (cid) => db.groups[cid.slice(2)];
const chatKey = (a, b) => [a, b].sort().join('|');
const convKey = (me, cid) => (isGroup(cid) ? cid : chatKey(me, cid));
function canAccess(me, cid) {
  if (isGroup(cid)) { const g = groupOf(cid); return Boolean(g && g.members.includes(me)); }
  return Boolean(db.users[me] && db.users[me].friends.includes(cid));
}
const peersOf = (me, cid) => (isGroup(cid) ? groupOf(cid).members : [me, cid]);
const cidFor = (viewer, sender, cid) => (isGroup(cid) ? cid : viewer === sender ? cid : sender);
const groupsOf = (u) => Object.values(db.groups).filter((g) => g.members.includes(u));
function related(u) {
  const s = new Set([u]); const me = db.users[u];
  if (!me) return s;
  for (const x of [...me.friends, ...me.incoming, ...me.outgoing]) s.add(x);
  for (const g of groupsOf(u)) for (const m of g.members) s.add(m);
  return s;
}
function lastInfo(arr) {
  const l = arr[arr.length - 1];
  return l ? { from: l.from, t: l.t, text: l.text || '', att: l.att ? { name: l.att.name, kind: l.att.kind } : null, sys: l.sys || null } : null;
}
function stateFor(u) {
  const me = db.users[u], profiles = {};
  const addP = (n) => { if (db.users[n] && !profiles[n]) profiles[n] = pubProfile(n); };
  const unread = (cid, arr) => { const rd = (me.read && me.read[cid]) || 0; return arr.filter((m) => !m.sys && m.from !== u && m.id > rd).length; };
  addP(u); [...me.friends, ...me.incoming, ...me.outgoing].forEach(addP);
  const groups = groupsOf(u).map((g) => {
    g.members.forEach(addP);
    const arr = db.chats['g:' + g.id] || [];
    return { id: g.id, name: g.name, owner: g.owner, members: g.members, online: g.members.filter(isOnline), unread: unread('g:' + g.id, arr), last: lastInfo(arr) };
  });
  return {
    me: u, maxMB: MAX_MB, profiles, groups,
    friends: me.friends.map((f) => {
      const arr = db.chats[chatKey(u, f)] || [];
      return { name: f, online: isOnline(f), unread: unread(f, arr), last: lastInfo(arr) };
    }),
    incoming: me.incoming, outgoing: me.outgoing,
  };
}
function sendTo(u, event, data) {
  const set = clients.get(u);
  if (!set) return false;
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const r of set) r.write(msg);
  return set.size > 0;
}
function pushState(u) { if (db.users[u]) sendTo(u, 'state', stateFor(u)); }
function pushRelated(u) { for (const x of related(u)) pushState(x); }

function addMsg(from, cid, body) {
  const key = convKey(from, cid);
  const arr = (db.chats[key] ||= []);
  const m = { id: (arr.length ? arr[arr.length - 1].id : 0) + 1, from, t: Date.now(), ...body };
  arr.push(m);
  if (arr.length > 300) arr.splice(0, arr.length - 300);
  save();
  for (const r of peersOf(from, cid)) { sendTo(r, 'chat', { with: cidFor(r, from, cid), msg: m }); pushState(r); }
  return m;
}
function sniffImage(b) { // só estes formatos aparecem como foto; o resto vira download
  if (b.length > 12 && b[0] === 0x89 && b[1] === 0x50 && b[2] === 0x4e && b[3] === 0x47) return 'image/png';
  if (b.length > 3 && b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff) return 'image/jpeg';
  if (b.length > 6 && b.toString('latin1', 0, 4) === 'GIF8') return 'image/gif';
  if (b.length > 12 && b.toString('latin1', 0, 4) === 'RIFF' && b.toString('latin1', 8, 12) === 'WEBP') return 'image/webp';
  return null;
}
const cleanName = (n) => String(n || 'arquivo').replace(/[\\/\u0000-\u001f<>:"|?*]/g, '_').slice(0, 120) || 'arquivo';
async function blobPut(id, buf) {
  await fs.promises.writeFile(path.join(UPLOADS, id), buf);
  if (USE_REMOTE && buf.length <= REMOTE_BLOB_MAX) {
    remote(['SET', 'lume:f:' + id, buf.toString('base64')]).catch((e) => console.error('Falha ao guardar arquivo no Upstash:', e.message));
  }
}
async function blobGet(id) {
  try { return await fs.promises.readFile(path.join(UPLOADS, id)); } catch (_) {}
  if (USE_REMOTE) {
    try {
      const v = await remote(['GET', 'lume:f:' + id]);
      if (v) { const b = Buffer.from(v, 'base64'); fs.promises.writeFile(path.join(UPLOADS, id), b).catch(() => {}); return b; }
    } catch (_) {}
  }
  return null;
}
function blobDel(id) {
  if (!id) return;
  delete db.files[id];
  fs.promises.unlink(path.join(UPLOADS, id)).catch(() => {});
  if (USE_REMOTE) remote(['DEL', 'lume:f:' + id]).catch(() => {});
}
function fileAllowed(me, meta) {
  if (meta.pub) return true; // foto de perfil e banner
  if (meta.key) return isGroup(meta.key) ? Boolean(groupOf(meta.key) && groupOf(meta.key).members.includes(me)) : meta.key.split('|').includes(me);
  return meta.a === me || meta.b === me; // arquivos antigos
}
// resolve a conversa pedida ({to} ou {group}) e confere se o usuário pode usá-la
function convFrom(me, o) {
  const cid = o.group ? 'g:' + String(o.group).toLowerCase() : String(o.to || o.name || o.with || '').toLowerCase().trim();
  return cid && canAccess(me, cid) ? cid : null;
}

// limite simples de tentativas por IP
const attempts = new Map();
function tooMany(ip) {
  const now = Date.now();
  const a = (attempts.get(ip) || []).filter((t) => now - t < 60000);
  a.push(now); attempts.set(ip, a);
  return a.length > 12;
}

// ---------- rotas da API ----------
async function api(req, res, url) {
  const ip = req.socket.remoteAddress;
  const route = url.pathname;
  const q = (k) => String(url.searchParams.get(k) || '');

  if (route === '/api/register' || route === '/api/login') {
    if (req.method !== 'POST') return json(res, 405, { error: 'método' });
    if (tooMany(ip)) return json(res, 429, { error: 'Muitas tentativas. Espere um minuto.' });
    const b = await readBody(req);
    const name = String(b.name || '').toLowerCase().trim();
    const pw = String(b.password || '');
    if (!NAME_RE.test(name)) return json(res, 400, { error: 'Usuário: 3 a 20 letras minúsculas, números ou _' });
    if (pw.length < 6 || pw.length > 100) return json(res, 400, { error: 'A senha precisa ter de 6 a 100 caracteres' });

    if (route === '/api/register') {
      if (db.users[name]) return json(res, 409, { error: 'Esse usuário já existe' });
      const salt = crypto.randomBytes(16).toString('hex');
      db.users[name] = { salt, hash: hashPw(pw, salt), friends: [], incoming: [], outgoing: [], read: {}, profile: {} };
    } else {
      const u = db.users[name];
      const ok = u && crypto.timingSafeEqual(Buffer.from(hashPw(pw, u.salt), 'hex'), Buffer.from(u.hash, 'hex'));
      if (!ok) return json(res, 401, { error: 'Usuário ou senha incorretos' });
    }
    const token = crypto.randomBytes(24).toString('hex');
    db.sessions[token] = name;
    save();
    return json(res, 200, { token, name });
  }

  const me = authUser(req, url);
  if (!me) return json(res, 401, { error: 'Entre na sua conta' });
  const mu = db.users[me];

  if (route === '/api/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store',
      Connection: 'keep-alive', 'X-Accel-Buffering': 'no',
    });
    res.write('retry: 2000\n\n');
    if (!clients.has(me)) clients.set(me, new Set());
    const wasOnline = isOnline(me);
    clients.get(me).add(res);
    if (!wasOnline) pushRelated(me); else pushState(me);
    const ping = setInterval(() => res.write(': ping\n\n'), 20000);
    req.on('close', () => {
      clearInterval(ping);
      const set = clients.get(me);
      if (set) { set.delete(res); if (!set.size) { clients.delete(me); pushRelated(me); } }
    });
    return;
  }

  if (route === '/api/state') return json(res, 200, stateFor(me));

  if (route === '/api/logout' && req.method === 'POST') {
    const h = req.headers.authorization || '';
    delete db.sessions[h.slice(7)]; save();
    return json(res, 200, { ok: true });
  }

  // ----- leitura: histórico e arquivos -----
  if (route === '/api/chat' && req.method === 'GET') {
    const cid = convFrom(me, { group: q('group'), with: q('with') });
    if (!cid) return json(res, 403, { error: 'Você não faz parte dessa conversa' });
    return json(res, 200, { messages: (db.chats[convKey(me, cid)] || []).slice(-150) });
  }
  const fm = route.match(/^\/api\/file\/([a-f0-9]{24})$/);
  if (fm && req.method === 'GET') {
    const meta = db.files[fm[1]];
    if (!meta || !fileAllowed(me, meta)) return json(res, 404, { error: 'Arquivo não encontrado' });
    const buf = await blobGet(fm[1]);
    if (!buf) return json(res, 410, { error: 'Arquivo não está mais disponível' });
    const img = sniffImage(buf);
    res.writeHead(200, {
      'Content-Type': img || 'application/octet-stream', // nunca serve HTML/SVG/JS: tudo que não é foto é só download
      'Content-Length': buf.length,
      'X-Content-Type-Options': 'nosniff',
      'Content-Security-Policy': "default-src 'none'; sandbox",
      'Cache-Control': 'private, max-age=3600',
    });
    return res.end(buf);
  }

  // ----- envio de arquivos (corpo binário) -----
  if (route === '/api/chat/upload') {
    if (req.method !== 'POST') return json(res, 405, { error: 'método' });
    let buf;
    try { buf = await readRaw(req, MAX_FILE); }
    catch (_) { return json(res, 413, { error: `Arquivo grande demais (limite ${MAX_MB} MB)` }); }
    const cid = convFrom(me, { group: q('group'), to: q('to') });
    if (!cid) return json(res, 403, { error: 'Você não faz parte dessa conversa' });
    if (!buf.length) return json(res, 400, { error: 'Arquivo vazio' });
    const id = crypto.randomBytes(12).toString('hex');
    await blobPut(id, buf);
    const kind = sniffImage(buf) ? 'image' : 'file';
    const name = cleanName(q('name'));
    db.files[id] = { a: me, key: convKey(me, cid), name, size: buf.length };
    return json(res, 200, { ok: true, msg: addMsg(me, cid, { att: { id, name, size: buf.length, kind } }) });
  }
  if (route === '/api/profile/image') {
    if (req.method !== 'POST') return json(res, 405, { error: 'método' });
    const kind = q('kind');
    if (kind !== 'avatar' && kind !== 'banner') return json(res, 400, { error: 'Tipo de imagem inválido' });
    let buf;
    try { buf = await readRaw(req, MAX_PROFILE_IMG); }
    catch (_) { return json(res, 413, { error: 'Imagem grande demais (limite 2 MB)' }); }
    const key = kind === 'avatar' ? 'av' : 'bn';
    mu.profile ||= {};
    const old = mu.profile[key];
    if (q('remove') === '1') { mu.profile[key] = null; blobDel(old); }
    else {
      if (!sniffImage(buf)) return json(res, 400, { error: 'Envie uma imagem JPG, PNG, GIF ou WebP' });
      const id = crypto.randomBytes(12).toString('hex');
      await blobPut(id, buf);
      db.files[id] = { a: me, pub: true, name: kind, size: buf.length };
      mu.profile[key] = id; blobDel(old);
    }
    save(); pushRelated(me);
    return json(res, 200, { ok: true, profile: pubProfile(me) });
  }

  if (req.method !== 'POST') return json(res, 405, { error: 'método' });
  const b = await readBody(req);
  const target = String(b.name || b.to || '').toLowerCase().trim();

  // ----- amigos -----
  if (route === '/api/friend/add') {
    if (target === me) return json(res, 400, { error: 'Você não pode se adicionar' });
    const t = db.users[target];
    if (!t) return json(res, 404, { error: 'Usuário não encontrado' });
    if (mu.friends.includes(target)) return json(res, 400, { error: 'Vocês já são amigos' });
    if (mu.incoming.includes(target)) { // o outro já tinha pedido: vira amizade
      mu.incoming = mu.incoming.filter((x) => x !== target);
      t.outgoing = t.outgoing.filter((x) => x !== me);
      mu.friends.push(target); t.friends.push(me);
    } else if (!mu.outgoing.includes(target)) {
      mu.outgoing.push(target); t.incoming.push(me);
    }
    save(); pushState(me); pushState(target);
    return json(res, 200, { ok: true });
  }
  if (route === '/api/friend/accept' || route === '/api/friend/decline') {
    const t = db.users[target];
    if (!t || !mu.incoming.includes(target)) return json(res, 404, { error: 'Pedido não encontrado' });
    mu.incoming = mu.incoming.filter((x) => x !== target);
    t.outgoing = t.outgoing.filter((x) => x !== me);
    if (route === '/api/friend/accept') { mu.friends.push(target); t.friends.push(me); }
    save(); pushState(me); pushState(target);
    return json(res, 200, { ok: true });
  }
  if (route === '/api/friend/remove') {
    const t = db.users[target];
    if (!t) return json(res, 404, { error: 'Usuário não encontrado' });
    mu.friends = mu.friends.filter((x) => x !== target);
    t.friends = t.friends.filter((x) => x !== me);
    save(); pushState(me); pushState(target);
    return json(res, 200, { ok: true });
  }

  // ----- perfil -----
  if (route === '/api/profile') {
    const p = (mu.profile ||= {});
    if ('dn' in b) p.dn = clean(b.dn, 30);
    if ('bio' in b) p.bio = clean(b.bio, 140);
    if ('hue' in b) p.hue = b.hue === null ? null : Math.max(0, Math.min(360, Math.round(Number(b.hue) || 0)));
    save(); pushRelated(me);
    return json(res, 200, { ok: true, profile: pubProfile(me) });
  }

  // ----- chamadas (sinalização entre amigos; o conteúdo é repassado sem leitura) -----
  if (route === '/api/signal') {
    if (!mu.friends.includes(target)) return json(res, 403, { error: 'Só é possível ligar para amigos' });
    return json(res, 200, { delivered: sendTo(target, 'signal', { from: me, data: b.data }) });
  }

  // ----- chat -----
  if (route === '/api/chat/send') {
    const cid = convFrom(me, b);
    if (!cid) return json(res, 403, { error: 'Você não faz parte dessa conversa' });
    const text = String(b.text || '').trim().slice(0, 2000);
    if (!text) return json(res, 400, { error: 'Mensagem vazia' });
    return json(res, 200, { ok: true, msg: addMsg(me, cid, { text }) });
  }
  if (route === '/api/chat/read') {
    const cid = convFrom(me, b);
    if (!cid) return json(res, 403, { error: 'Você não faz parte dessa conversa' });
    const arr = db.chats[convKey(me, cid)] || [];
    (mu.read ||= {})[cid] = arr.length ? arr[arr.length - 1].id : 0;
    save(); pushState(me);
    return json(res, 200, { ok: true });
  }
  if (route === '/api/chat/typing') {
    const cid = convFrom(me, b);
    if (!cid) return json(res, 403, { error: 'Você não faz parte dessa conversa' });
    for (const r of peersOf(me, cid)) if (r !== me) sendTo(r, 'typing', { cid: cidFor(r, me, cid), from: me });
    return json(res, 200, { ok: true });
  }

  // ----- grupos -----
  if (route === '/api/group/create') {
    const name = clean(b.name, 40);
    const members = [...new Set((Array.isArray(b.members) ? b.members : []).map((x) => String(x).toLowerCase()))].filter((x) => x !== me);
    if (!name) return json(res, 400, { error: 'Dê um nome ao grupo' });
    if (members.length < 2) return json(res, 400, { error: 'Escolha pelo menos 2 amigos' });
    if (members.length > 29) return json(res, 400, { error: 'Um grupo pode ter até 30 pessoas' });
    if (!members.every((x) => mu.friends.includes(x))) return json(res, 403, { error: 'Só é possível adicionar seus amigos' });
    const id = crypto.randomBytes(4).toString('hex');
    db.groups[id] = { id, name, owner: me, members: [me, ...members], created: Date.now() };
    addMsg(me, 'g:' + id, { sys: { k: 'created', by: me } });
    return json(res, 200, { ok: true, id });
  }
  if (route.startsWith('/api/group/')) {
    const g = db.groups[String(b.id || '').toLowerCase()];
    if (!g || !g.members.includes(me)) return json(res, 404, { error: 'Grupo não encontrado' });
    const cid = 'g:' + g.id;
    if (route === '/api/group/rename') {
      if (g.owner !== me) return json(res, 403, { error: 'Só quem criou o grupo pode mudar o nome' });
      const name = clean(b.name, 40); if (!name) return json(res, 400, { error: 'Dê um nome ao grupo' });
      g.name = name; addMsg(me, cid, { sys: { k: 'renamed', by: me, name } });
      return json(res, 200, { ok: true });
    }
    if (route === '/api/group/add') {
      const who = String(b.who || '').toLowerCase();
      if (!mu.friends.includes(who)) return json(res, 403, { error: 'Só é possível adicionar seus amigos' });
      if (g.members.includes(who)) return json(res, 400, { error: 'Essa pessoa já está no grupo' });
      if (g.members.length >= 30) return json(res, 400, { error: 'O grupo está cheio' });
      g.members.push(who); addMsg(me, cid, { sys: { k: 'added', by: me, who } });
      return json(res, 200, { ok: true });
    }
    if (route === '/api/group/leave') {
      addMsg(me, cid, { sys: { k: 'left', by: me } });
      g.members = g.members.filter((x) => x !== me);
      if (mu.read) delete mu.read[cid];
      if (!g.members.length) { delete db.groups[g.id]; delete db.chats[cid]; }
      else if (g.owner === me) g.owner = g.members[0];
      save(); pushState(me); for (const m of g.members) pushState(m);
      return json(res, 200, { ok: true });
    }
  }
  return json(res, 404, { error: 'rota' });
}

// ---------- arquivos estáticos ----------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.json': 'application/json', '.png': 'image/png' };
function serveStatic(req, res, url) {
  let p = decodeURIComponent(url.pathname);
  if (p === '/') p = '/index.html';
  const file = path.normalize(path.join(PUBLIC, p));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); return res.end('Não encontrado'); }
    res.writeHead(200, {
      'Content-Type': MIME[path.extname(file)] || 'application/octet-stream',
      'Cache-Control': 'no-cache',
      'X-Content-Type-Options': 'nosniff',
      'Permissions-Policy': 'camera=(self), microphone=(self), display-capture=(self)',
    });
    res.end(buf);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  try {
    if (url.pathname.startsWith('/api/')) await api(req, res, url);
    else serveStatic(req, res, url);
  } catch (e) {
    if (!res.headersSent) json(res, 400, { error: 'Requisição inválida' });
  }
});

load()
  .then(() => server.listen(PORT, () => console.log(`Lume rodando na porta ${PORT} (http://localhost:${PORT})`)))
  .catch((e) => { console.error('Não consegui carregar os dados:', e.message); process.exit(1); });
