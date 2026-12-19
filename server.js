// Сервер мультиплеера Poligon: комнаты по 4-значному коду, сервер только пересылает сообщения.
// Всю игровую логику (боты, волны) считает хост-игрок.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const rooms = new Map(); // код → { code, max, started, hostId, players: Map(id → {id, ws, name, num, av}) }
let nextId = 1;

const server = http.createServer((req, res) => {
  // Обычный запрос в браузере / пинг от UptimeRobot — просто показываем, что сервер жив
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
  let online = 0; rooms.forEach(r => online += r.players.size);
  res.end(JSON.stringify({ ok: true, name: 'Poligon', rooms: rooms.size, online }));
});

const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f]/g, ' ').slice(0, n);
const toAll = (room, o, exceptId) => room.players.forEach(p => { if (p.id !== exceptId) send(p.ws, o); });

function sendPeers(room) {
  toAll(room, {
    t: 'peers', max: room.max, host: room.hostId,
    list: [...room.players.values()].map(p => ({ id: p.id, name: p.name, num: p.num, av: p.av }))
  });
}

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(1000 + Math.floor(Math.random() * 9000));
    if (!rooms.has(c)) return c;
  }
  return null;
}

function leave(ws) {
  const room = ws.room; if (!room) return;
  room.players.delete(ws.pid); ws.room = null;
  if (!room.players.size) { rooms.delete(room.code); return; }
  if (room.hostId === ws.pid) room.hostId = room.players.keys().next().value; // хостом становится следующий игрок
  sendPeers(room);
}

wss.on('connection', ws => {
  ws.pid = nextId++; ws.room = null; ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;

    if (!ws.room) { // первое сообщение: создать комнату или войти по коду
      if (m.t !== 'create' && m.t !== 'join') return;
      const me = { id: ws.pid, ws, name: clean(m.name, 14) || 'Игрок', num: +m.num || 0, av: Number.isInteger(m.av) ? m.av : null };
      let room;
      if (m.t === 'create') {
        const code = newCode(); if (!code) return send(ws, { t: 'err', m: 'Сервер переполнен, попробуйте позже' });
        room = { code, max: Math.max(2, Math.min(8, +m.max || 4)), started: false, hostId: ws.pid, players: new Map() };
        rooms.set(code, room);
      } else {
        room = rooms.get(clean(m.code, 4));
        if (!room) return send(ws, { t: 'err', m: 'Лобби с таким кодом не найдено' });
        if (room.players.size >= room.max) return send(ws, { t: 'err', m: 'Лобби заполнено' });
      }
      room.players.set(ws.pid, me); ws.room = room;
      send(ws, { t: 'joined', id: ws.pid, code: room.code, max: room.max, host: room.hostId === ws.pid, started: room.started });
      sendPeers(room);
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
      toAll(room, m, id);
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

// Проверка живых соединений (заодно не даёт прокси оборвать «тихие» подключения)
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.alive) return ws.terminate();
    ws.alive = false; try { ws.ping(); } catch (e) {}
  });
}, 30000);

server.listen(PORT, () => console.log('Poligon server on port ' + PORT));
