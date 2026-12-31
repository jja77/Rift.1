// Rift room server: serves the game and passes messages between the two players in a room.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});

const rooms = new Map(); // code -> { host, guests, team, started }
let waiting = null, quickId = 0; // the player waiting for a random opponent
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });
const send = (ws, msg) => { if (ws && ws.readyState === 1) ws.send(typeof msg === 'string' ? msg : JSON.stringify(msg)); };

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('message', data => {
    const text = data.toString();
    let m;
    try { m = JSON.parse(text); } catch { return; }
    if (m.t === 'quick' && !ws.code) {
      if (waiting && waiting !== ws && waiting.readyState === 1) {
        const host = waiting;
        waiting = null;
        const code = 'q' + ++quickId;
        rooms.set(code, { host, guests: [ws], team: false });
        host.code = ws.code = code;
        ws.slot = 1;
        send(host, { t: 'start', ch: m.ch });
        send(ws, { t: 'joined', slot: 1 });
      } else {
        waiting = ws;
        send(ws, { t: 'wait' });
      }
    } else if (m.t === 'host' && !ws.code) {
      let code;
      do code = String(1000 + Math.floor(Math.random() * 9000)); while (rooms.has(code));
      rooms.set(code, { host: ws, guests: [], team: !!m.team, started: false });
      ws.code = code;
      send(ws, { t: 'code', code });
    } else if (m.t === 'join' && !ws.code) {
      const room = rooms.get(m.code);
      // slots 1 to 3; a one-on-one room only has slot 1
      const free = room && [1, 2, 3].slice(0, room.team ? 3 : 1).find(n => !room.guests.some(g => g.slot === n));
      if (!free || room.started) return send(ws, { t: 'error', msg: '방이 없거나 이미 시작했어요' });
      ws.slot = free;
      ws.code = m.code;
      room.guests.push(ws);
      if (room.team) send(room.host, { t: 'p', slot: free, ch: m.ch });
      else send(room.host, { t: 'start', ch: m.ch });
      send(ws, { t: 'joined', slot: free, team: room.team });
    } else {
      const room = rooms.get(ws.code);
      if (!room) return;
      if (room.host === ws) {
        if (m.t === 's') room.started = true;
        room.guests.forEach(g => {
          // drop old game frames for a slow connection so the delay does not grow
          if (m.t === 's' && !m.end && !m.menu && g.bufferedAmount > 65536) return;
          send(g, text);
        });
      } else {
        send(room.host, { ...m, slot: ws.slot });
      }
    }
  });
  ws.on('close', () => {
    if (waiting === ws) waiting = null;
    const room = rooms.get(ws.code);
    if (!room) return;
    if (room.host !== ws && room.team) {
      // a teammate or opponent dropped: a bot takes over
      room.guests = room.guests.filter(g => g !== ws);
      send(room.host, { t: 'left', slot: ws.slot });
      return;
    }
    [room.host, ...room.guests].forEach(o => o !== ws && send(o, { t: 'bye' }));
    rooms.delete(ws.code);
  });
});

setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(process.env.PORT || 3000, () => console.log('Rift server ready'));
