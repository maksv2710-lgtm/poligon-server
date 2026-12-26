// Сервер Poligon: аккаунты, должности, баны/муты (хранятся в Upstash Redis) + лобби мультиплеера (WebSocket).
// Переменные окружения (Render → Environment):
//   UPSTASH_REDIS_REST_URL, UPSTASH_REDIS_REST_TOKEN — база данных (без неё всё хранится в памяти и пропадает при перезапуске)
//   DEV_PASS — пароль разработчика: ник fidi_midi можно зарегистрировать только с этим паролем
const http = require('http');
const crypto = require('crypto');
const { promisify } = require('util');
const { WebSocketServer } = require('ws');
const scrypt = promisify(crypto.scrypt);
const fs = require('fs'), path = require('path'), zlib = require('zlib');

// ---------- Обновления игры ----------
// game.html лежит рядом с server.js; номер версии берётся из <meta name="game-version" content="120">
let GAME = null;
try {
  const buf = fs.readFileSync(path.join(__dirname, 'game.html'));
  const m = buf.toString('utf8').match(/<meta name="game-version" content="(\d+)"/);
  if (m) { GAME = { v: +m[1], buf, gz: zlib.gzipSync(buf) }; console.log('Игра версии ' + GAME.v); }
  else console.warn('В game.html не найден номер версии');
} catch (e) { console.warn('game.html не найден — обновления отключены'); }

const PORT = process.env.PORT || 8080;
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL || '', REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const DEV_PASS = process.env.DEV_PASS || '';
const ADMIN_NICK = 'fidi_midi', DAY = 864e5;
const ALLOW_IMPORT = false; // true — при первой регистрации на сервере переносить очки/покупки из старого локального аккаунта (клиенту доверять нельзя, поэтому по умолчанию выключено)
const WAVE_REWARD = 100, WAVE_MIN_MS = 8000; // награда за волну и минимальная пауза между наградами одного аккаунта
const SHOP_W = new Map([[0, 0], [4, 2500], [2, 3000]]), SHOP_A = new Map([['torch', 1000]]), OLDP = new Map([[1, 150], [3, 500], [5, 1200], [6, 2500]]); // цены оружия и обвесов, возврат за снятое с продажи
const NICK_RE = /^[A-Za-z0-9А-Яа-яЁё_.\-]{3,12}$/;
if (!REDIS_URL) console.warn('ВНИМАНИЕ: база данных не подключена — аккаунты хранятся в памяти и пропадут при перезапуске');

// ---------- Хранилище ----------
const mem = new Map();
async function redis(cmd) {
  const r = await fetch(REDIS_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + REDIS_TOKEN }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
const dbGet = async k => REDIS_URL ? redis(['GET', k]) : (mem.has(k) ? mem.get(k) : null);
const dbSet = async (k, v, ex) => { if (!REDIS_URL) { mem.set(k, v); return; } await redis(ex ? ['SET', k, v, 'EX', String(ex)] : ['SET', k, v]); };
const dbDel = async k => { if (!REDIS_URL) { mem.delete(k); return; } await redis(['DEL', k]); };
const dbIncr = async k => { if (!REDIS_URL) { const n = (+mem.get(k) || 0) + 1; mem.set(k, String(n)); return n; } return +(await redis(['INCR', k])); };
async function dbScan(prefix) {
  if (!REDIS_URL) return [...mem.keys()].filter(k => k.startsWith(prefix));
  let cur = '0'; const keys = [];
  do { const r = await redis(['SCAN', cur, 'MATCH', prefix + '*', 'COUNT', '200']); cur = String(r[0]); keys.push(...r[1]); } while (cur !== '0');
  return keys;
}
const dbSetNx = async (k, v, ex) => { if (!REDIS_URL) { if (mem.has(k)) return false; mem.set(k, v); return true; } return (await redis(ex ? ['SET', k, v, 'NX', 'EX', String(ex)] : ['SET', k, v, 'NX'])) === 'OK'; };

// ---------- Аккаунты ----------
const accs = new Map(), toks = new Map(); // кэш в памяти (источник правды — база)
const lc = s => String(s || '').toLowerCase();
function normWal(a) { // приводит очки и покупки к допустимому виду (то же, что раньше делал клиент)
  if (typeof a.coins !== 'number' || !(a.coins >= 0)) a.coins = 0;
  const keep = [0]; for (const id of Array.isArray(a.owned) ? a.owned : [0]) { if (OLDP.has(id)) a.coins += OLDP.get(id); else if (SHOP_W.has(id) && !keep.includes(id)) keep.push(id); }
  a.coins = Math.min(a.coins, 1e9); a.owned = keep;
  a.sel = (Array.isArray(a.sel) ? a.sel : []).filter((id, i, r) => keep.includes(id) && r.indexOf(id) === i); if (!a.sel.length) a.sel = [keep.includes(a.eq) ? a.eq : 0];
  if (!a.sel.includes(a.eq)) a.eq = a.sel[0];
  a.ao = (Array.isArray(a.ao) ? a.ao : []).filter((k, i, r) => SHOP_A.has(k) && r.indexOf(k) === i);
  a.am = (Array.isArray(a.am) ? a.am : []).filter((k, i, r) => a.ao.includes(k) && r.indexOf(k) === i);
  return a;
}
async function getAcc(k) {
  k = lc(k); if (accs.has(k)) return accs.get(k);
  const v = await dbGet('acc:' + k); if (!v) return null;
  const a = normWal(JSON.parse(v)); cachePut(k, a); return a;
}
function cachePut(k, a) { accs.delete(k); accs.set(k, a); if (accs.size > 3000) accs.delete(accs.keys().next().value); }
async function putAcc(a) { const k = lc(a.nick); cachePut(k, a); await dbSet('acc:' + k, JSON.stringify(a)); }
async function tokNick(t) {
  t = String(t || ''); if (!/^[0-9a-f]{64}$/.test(t)) return null;
  if (toks.has(t)) return toks.get(t);
  const n = await dbGet('tok:' + t); if (n) { toks.set(t, n); if (toks.size > 5000) toks.delete(toks.keys().next().value); } return n || null;
}
async function newToken(k) { const t = crypto.randomBytes(32).toString('hex'); toks.set(t, k); await dbSet('tok:' + t, k, 90 * 86400); return t; }
const hashPw = async (pw, salt) => (await scrypt(pw, salt, 32)).toString('hex');
const pubAcc = a => ({ num: a.num, nick: a.nick, av: a.av, coins: a.coins, owned: a.owned, eq: a.eq, sel: a.sel, ao: a.ao, am: a.am, banUntil: a.banUntil || 0, banWhy: a.banWhy || '', banBy: a.banBy || '', muteUntil: a.muteUntil || 0, created: a.created });
function cleanProgress(d) { // весь прогресс (используется только при переносе старого аккаунта, если ALLOW_IMPORT)
  const o = {}; if (!d || typeof d !== 'object') return o;
  const ints = a => Array.isArray(a) ? [...new Set(a.filter(x => Number.isInteger(x) && x >= 0 && x < 100))].slice(0, 30) : null;
  const strs = a => Array.isArray(a) ? [...new Set(a.map(x => String(x).slice(0, 20)))].slice(0, 30) : null;
  if (Number.isInteger(d.av) && d.av >= 0 && d.av < 64) o.av = d.av;
  if (typeof d.coins === 'number' && isFinite(d.coins)) o.coins = Math.max(0, Math.min(1e9, Math.floor(d.coins)));
  const ow = ints(d.owned), se = ints(d.sel), ao = strs(d.ao), am = strs(d.am);
  if (ow && ow.length) o.owned = ow; if (se && se.length) o.sel = se; if (ao) o.ao = ao; if (am) o.am = am;
  if (Number.isInteger(d.eq) && d.eq >= 0 && d.eq < 100) o.eq = d.eq;
  return o;
}
function cleanData(d) { // то, что клиент имеет право менять сам: аватар и выбор оружия/обвесов. Очки и покупки — только через сервер
  const p = cleanProgress(d), o = {}; for (const k of ['av', 'eq', 'sel', 'am']) if (k in p) o[k] = p[k]; return o;
}

// ---------- Должности ----------
let staff = {}; // ник(lowercase) → adm | mod | test
const ready = (async () => {
  try {
    staff = JSON.parse((await dbGet('staff')) || '{}') || {};
    if ((await dbGet('seq_v2')) === null) { // однократно: номера всех существующих аккаунтов становятся 1, 2, 3… по порядку регистрации
      const list = []; for (const k of await dbScan('acc:')) { const v = await dbGet(k); if (v) list.push(JSON.parse(v)); }
      list.sort((a, b) => (a.created || 0) - (b.created || 0));
      for (const k of await dbScan('num:')) await dbDel(k);
      let n = 0; for (const a of list) { a.num = ++n; await dbSet('acc:' + lc(a.nick), JSON.stringify(a)); await dbSet('num:' + n, lc(a.nick)); }
      await dbSet('seq', String(n)); await dbSet('seq_v2', '1'); console.log('Номера аккаунтов пересчитаны: ' + n);
    }
  } catch (e) { console.error('startup', e.message); }
})();
const RANK = { dev: 4, adm: 3, mod: 2, test: 1 };
const PERM = { mute: ['dev', 'adm', 'mod'], kick: ['dev', 'adm', 'mod'], ban: ['dev', 'adm'] };
const roleOf = nick => { const k = lc(nick); return k === ADMIN_NICK ? 'dev' : (staff[k] || null); };
const rankOf = r => r ? RANK[r] : 0;

// ---------- HTTP API ----------
const H = { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS' };
const tries = new Map();
const tooMany = ip => { const now = Date.now(); let t = tries.get(ip); if (!t || now - t.t > 600000) t = { n: 0, t: now }; t.n++; tries.set(ip, t); return t.n > 30; };
const lastSave = new Map(), lastWave = new Map();
const bad = (err, code) => [code || 200, { ok: false, err }];

const allocNum = async k => { const n = await dbIncr('seq'); await dbSet('num:' + n, k); return n; }; // номера по порядку: 1, 2, 3…

const API = {
  async '/api/register'(b, req) {
    if (tooMany(req.ip)) return bad('Слишком много попыток, подождите несколько минут', 429);
    const nick = String(b.nick || '').trim(), pass = String(b.pass || ''), k = lc(nick);
    if (!NICK_RE.test(nick)) return bad('Ник: 3–12 символов (буквы, цифры, _ . -)');
    if (pass.length < 4 || pass.length > 64) return bad('Пароль: от 4 до 64 символов');
    if (k === ADMIN_NICK) { if (!DEV_PASS) return bad('Этот ник зарезервирован'); if (pass !== DEV_PASS) return bad('Для этого ника нужен пароль разработчика'); }
    if (!(await dbSetNx('nickres:' + k, '1', 30))) return bad('Такой ник уже занят'); // бронь ника: два одновременных запроса не пройдут оба
    try {
      if (await getAcc(k)) return bad('Такой ник уже занят');
      const imp = ALLOW_IMPORT ? cleanProgress(b.import) : cleanData(b.import), salt = crypto.randomBytes(16).toString('hex'), hash = await hashPw(pass, salt);
      const num = await allocNum(k); // номер берём в самом конце, когда регистрация уже точно удастся — без дыр в нумерации
      const a = normWal(Object.assign({ num, nick, salt, hash, av: Math.floor(Math.random() * 16), coins: 0, owned: [0], eq: 0, sel: [0], ao: [], am: [], banUntil: 0, banWhy: '', banBy: '', muteUntil: 0, created: Date.now() }, imp));
      await dbSet('acc:' + k, JSON.stringify(a)); cachePut(k, a);
      return [200, { ok: true, token: await newToken(k), acc: pubAcc(a) }];
    } finally { await dbDel('nickres:' + k).catch(() => {}); }
  },
  async '/api/login'(b, req) {
    if (tooMany(req.ip)) return bad('Слишком много попыток, подождите несколько минут', 429);
    const k = lc(String(b.nick || '').trim()), pass = String(b.pass || ''), a = k && await getAcc(k);
    if (!a) return bad('Неверный ник или пароль');
    const h = Buffer.from(await hashPw(pass, a.salt), 'hex'), r = Buffer.from(a.hash, 'hex');
    if (h.length !== r.length || !crypto.timingSafeEqual(h, r)) return bad('Неверный ник или пароль');
    return [200, { ok: true, token: await newToken(k), acc: pubAcc(a) }];
  },
  async '/api/me'(b) {
    const k = await tokNick(b.token), a = k && await getAcc(k);
    return a ? [200, { ok: true, acc: pubAcc(a) }] : bad('Сессия устарела, войдите заново', 401);
  },
  async '/api/save'(b) {
    const k = await tokNick(b.token), a = k && await getAcc(k);
    if (!a) return bad('Сессия устарела, войдите заново', 401);
    const now = Date.now(); if (now - (lastSave.get(k) || 0) < 1000) return bad('Слишком часто', 429); lastSave.set(k, now);
    Object.assign(a, cleanData(b.data)); normWal(a); await putAcc(a);
    return [200, { ok: true }];
  },
  async '/api/coins'(b) { // очки: награду за волну и команды разработчика считает сервер
    const k = await tokNick(b.token), a = k && await getAcc(k);
    if (!a) return bad('Сессия устарела, войдите заново', 401);
    const op = String(b.op);
    if (op === 'wave') {
      const now = Date.now(); if (now - (lastWave.get(k) || 0) < WAVE_MIN_MS) return [200, { ok: false, err: 'Слишком часто', coins: a.coins }];
      lastWave.set(k, now); a.coins = Math.min(1e9, a.coins + WAVE_REWARD);
    } else if (op === 'add' || op === 'set') {
      if (k !== ADMIN_NICK) return bad('Недостаточно прав', 403);
      const v = Math.floor(+b.v); if (!isFinite(v) || v < 0) return bad('Неверное число');
      a.coins = Math.min(1e9, op === 'add' ? a.coins + v : v);
    } else return bad('Неизвестная операция');
    await putAcc(a); return [200, { ok: true, coins: a.coins }];
  },
  async '/api/buy'(b) { // покупка: цену и наличие очков проверяет сервер
    const k = await tokNick(b.token), a = k && await getAcc(k);
    if (!a) return bad('Сессия устарела, войдите заново', 401);
    if (b.kind === 'w') {
      const id = +b.id; if (!SHOP_W.has(id)) return bad('Нет такого товара'); const price = SHOP_W.get(id);
      if (a.owned.includes(id)) return bad('Уже куплено'); if (a.coins < price) return bad('Не хватает очков');
      a.coins -= price; a.owned.push(id); if (!a.sel.includes(id)) a.sel.push(id); a.eq = id;
    } else if (b.kind === 'a') {
      const key = String(b.id); if (!SHOP_A.has(key)) return bad('Нет такого товара'); const price = SHOP_A.get(key);
      if (a.ao.includes(key)) return bad('Уже куплено'); if (a.coins < price) return bad('Не хватает очков');
      a.coins -= price; a.ao.push(key); a.am.push(key);
    } else return bad('Нет такого товара');
    await putAcc(a); return [200, { ok: true, acc: pubAcc(a) }];
  },
  async '/api/staff'(b) { // назначить / снять должность — только разработчик
    const k = await tokNick(b.token); if (k !== ADMIN_NICK) return bad('Недостаточно прав', 403);
    let q = String(b.q || '').trim().replace(/^№\s*/, ''); if (!q) return bad('Введите ник или номер аккаунта');
    let nick = q, num = 0;
    if (/^\d+$/.test(q)) {
      const nk = await dbGet('num:' + q); if (!nk) return bad('Аккаунт № ' + q + ' не найден');
      const a = await getAcc(nk); if (!a) return bad('Аккаунт № ' + q + ' не найден'); nick = a.nick; num = a.num;
    } else { const a = await getAcc(q); if (a) { nick = a.nick; num = a.num; } }
    if (!NICK_RE.test(nick)) return bad('Ник: 3–12 символов (буквы, цифры, _ . -)');
    if (lc(nick) === ADMIN_NICK) return bad(ADMIN_NICK + ' — разработчик всегда, его должность не меняется');
    if (b.role) { if (!RANK[b.role] || b.role === 'dev') return bad('Неизвестная должность'); staff[lc(nick)] = b.role; }
    else { if (!staff[lc(nick)]) return bad(nick + ' не состоит в персонале'); delete staff[lc(nick)]; }
    await dbSet('staff', JSON.stringify(staff));
    wss.clients.forEach(c => send(c, { t: 'ev', k: 'staff', by: ADMIN_NICK, l: staff }));
    return [200, { ok: true, nick, num, staff }];
  }
};

const readBody = req => new Promise((res, rej) => {
  let s = ''; req.on('data', c => { s += c; if (s.length > 100000) { req.destroy(); rej(new Error('big')); } });
  req.on('end', () => { try { res(s ? JSON.parse(s) : {}); } catch (e) { res({}); } }); req.on('error', rej);
});

const server = http.createServer(async (req, res) => {
  const url = (req.url || '').split('?')[0], out = (code, o) => { res.writeHead(code, H); res.end(JSON.stringify(o)); };
  req.ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (req.method === 'OPTIONS') { res.writeHead(204, H); return res.end(); }
  try {
    if (req.method === 'GET' && url === '/api/version') return out(200, GAME ? { ok: true, v: GAME.v } : { ok: false, err: 'Нет файла игры' });
    if (req.method === 'GET' && url === '/play' && GAME) { // сама игра: для лаунчера и для запуска по ссылке
      const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
      res.writeHead(200, Object.assign({ 'Content-Type': 'text/html; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-cache' }, gz ? { 'Content-Encoding': 'gzip' } : {}));
      return res.end(gz ? GAME.gz : GAME.buf);
    }
    if (req.method === 'GET' && url === '/api/staff') { await ready; return out(200, { ok: true, staff }); }
    if (req.method === 'POST' && API[url]) { const b = await readBody(req); await ready; const [code, o] = await API[url](b && typeof b === 'object' ? b : {}, req); return out(code, o); }
    let online = 0; rooms.forEach(r => online += r.players.size); // обычный запрос / — проверка, что сервер жив
    out(200, { ok: true, name: 'Poligon', rooms: rooms.size, online, db: !!REDIS_URL });
  } catch (e) { console.error(url, e.message); out(500, { ok: false, err: 'Ошибка сервера, попробуйте ещё раз' }); }
});

// ---------- Лобби (WebSocket) ----------
const rooms = new Map(); // код → { code, pub, max, started, hostId, players: Map(id → {id, ws, name, num, av}) }
let nextId = 1;
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f]/g, ' ').slice(0, n);
const toAll = (room, o, exceptId) => room.players.forEach(p => { if (p.id !== exceptId) send(p.ws, o); });
const fmtDur = ms => { const m = Math.ceil(ms / 60000); return ms > 3650 * DAY ? 'навсегда' : m < 60 ? m + ' мин' : m < 1440 ? Math.round(m / 60) + ' ч' : Math.round(m / 1440) + ' дн'; };

function sendPeers(room) {
  toAll(room, { t: 'peers', code: room.code, pub: room.pub, max: room.max, host: room.hostId, list: [...room.players.values()].map(p => ({ id: p.id, name: p.name, num: p.num, av: p.av })) });
}
function newCode() { for (let i = 0; i < 200; i++) { const c = String(1000 + Math.floor(Math.random() * 9000)); if (!rooms.has(c)) return c; } return null; }
function leave(ws) {
  const room = ws.room; if (!room) return;
  room.players.delete(ws.pid); ws.room = null;
  if (!room.players.size) { rooms.delete(room.code); return; }
  if (room.hostId === ws.pid) room.hostId = room.players.keys().next().value; // хостом становится следующий игрок
  sendPeers(room);
}

async function moderate(ws, m) { // проверка прав модерации на сервере и запись мута/бана в аккаунт
  const a = m.a, need = a === 'kick' ? 'kick' : a === 'ban' ? 'ban' : (a === 'mute' || a === 'unmute') ? 'mute' : null;
  const sr = roleOf(ws.nick), tn = clean(m.tn, 14), tk = lc(tn);
  if (!need || !sr || !tn || !PERM[need].includes(sr) || rankOf(sr) <= rankOf(roleOf(tk))) return false;
  const ms = Math.max(0, Math.min(+m.ms || 0, 36500 * DAY)); if (a === 'ban' && sr === 'adm' && ms > 7 * DAY) return false;
  m.by = ws.nick; m.tn = tn; m.ms = ms; m.why = clean(m.why, 40);
  const t = await getAcc(tk);
  if (t) {
    if (a === 'mute') t.muteUntil = Date.now() + ms; else if (a === 'unmute') t.muteUntil = 0;
    else if (a === 'ban') { t.banUntil = Date.now() + ms; t.banWhy = m.why; t.banBy = ws.nick; }
    if (a !== 'kick') await putAcc(t);
  }
  return true;
}

wss.on('connection', ws => {
  ws.pid = nextId++; ws.room = null; ws.alive = true; ws.nick = '';
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', async raw => {
    try {
      let m; try { m = JSON.parse(raw); } catch (e) { return; }
      if (!m || typeof m !== 'object') return;

      if (!ws.room) { // первое сообщение: список лобби, создать, войти по коду или быстрая игра
        if (m.t === 'list') { // открытые лобби, в которые ещё можно зайти
          const list = [];
          rooms.forEach(r => { if (r.pub && !r.started && r.players.size < r.max && list.length < 30) list.push({ code: r.code, host: r.players.get(r.hostId).name, n: r.players.size, max: r.max }); });
          return send(ws, { t: 'rooms', list });
        }
        if (m.t !== 'create' && m.t !== 'join' && m.t !== 'quick') return;
        if (ws.joining) return; ws.joining = true;
        try {
          await ready; const nk = await tokNick(m.token), acc = nk && await getAcc(nk);
          if (!acc) return send(ws, { t: 'err', m: 'Войдите в аккаунт заново' });
          if (acc.banUntil > Date.now()) return send(ws, { t: 'err', m: 'Вы заблокированы в мультиплеере' + (acc.banWhy ? ' (' + acc.banWhy + ')' : '') + ': осталось ' + fmtDur(acc.banUntil - Date.now()) });
          const me = { id: ws.pid, ws, name: acc.nick, num: acc.num, av: acc.av };
          let room;
          if (m.t === 'quick') { // быстрая игра: самое заполненное открытое лобби, иначе создаём новое открытое
            for (const r of rooms.values()) if (r.pub && !r.started && r.players.size < r.max && (!room || r.players.size > room.players.size)) room = r;
          }
          if (!room && (m.t === 'create' || m.t === 'quick')) {
            const code = newCode(); if (!code) return send(ws, { t: 'err', m: 'Сервер переполнен, попробуйте позже' });
            room = { code, pub: m.t === 'quick' ? true : !!m.pub, max: m.t === 'quick' ? 4 : Math.max(2, Math.min(8, +m.max || 4)), started: false, hostId: ws.pid, players: new Map() };
            rooms.set(code, room);
          } else if (!room) {
            room = rooms.get(clean(m.code, 4));
            if (!room) return send(ws, { t: 'err', m: 'Лобби с таким кодом не найдено' });
            if (room.players.size >= room.max) return send(ws, { t: 'err', m: 'Лобби заполнено' });
          }
          ws.nick = acc.nick; room.players.set(ws.pid, me); ws.room = room;
          send(ws, { t: 'joined', id: ws.pid, code: room.code, max: room.max, pub: room.pub, host: room.hostId === ws.pid, started: room.started });
          send(ws, { t: 'ev', k: 'staff', by: ADMIN_NICK, l: staff });
          sendPeers(room);
        } finally { ws.joining = false; }
        return;
      }

      const room = ws.room, id = ws.pid;
      if (m.t === 'start') { // начать игру может только хост
        if (room.hostId !== id || room.started) return;
        room.started = true; toAll(room, { t: 'start' });
      } else if (m.t === 'st') { // позиция игрока
        m.id = id; toAll(room, m, id);
      } else if (m.t === 'bots') { // снимок ботов — только от хоста
        if (room.hostId !== id) return; toAll(room, m, id);
      } else if (m.t === 'ev') { // события: урон, выстрелы, чат, модерация и т.д.
        if (m.k === 'staff') return; // должности рассылает только сервер
        if (m.k === 'chat') {
          const a = await getAcc(ws.nick); if (a && a.muteUntil > Date.now()) return;
          m.n = ws.nick; m.x = clean(m.x, 120);
        } else if (m.k === 'adm') { if (!(await moderate(ws, m))) return; }
        toAll(room, m, id);
      }
    } catch (e) { console.error('ws', e.message); }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

// Проверка живых соединений (заодно не даёт прокси оборвать «тихие» подключения)
setInterval(() => {
  wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; try { ws.ping(); } catch (e) {} });
  const now = Date.now(); tries.forEach((t, ip) => { if (now - t.t > 600000) tries.delete(ip); });
}, 30000);

server.listen(PORT, () => console.log('Poligon server on port ' + PORT));
