// Rift room server: serves the game and passes messages between the two players in a room.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});

const rooms = new Map(); // code -> { host, guest, ch }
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
        rooms.set(code, { host, guest: ws });
        host.code = ws.code = code;
        send(host, { t: 'start', ch: m.ch });
        send(ws, { t: 'joined' });
      } else {
        waiting = ws;
        send(ws, { t: 'wait' });
      }
    } else if (m.t === 'host' && !ws.code) {
      let code;
      do code = String(1000 + Math.floor(Math.random() * 9000)); while (rooms.has(code));
      rooms.set(code, { host: ws, guest: null, ch: m.ch });
      ws.code = code;
      send(ws, { t: 'code', code });
    } else if (m.t === 'join' && !ws.code) {
      const room = rooms.get(m.code);
      if (!room || room.guest) return send(ws, { t: 'error', msg: '방이 없거나 이미 찼어요' });
      room.guest = ws;
      ws.code = m.code;
      send(room.host, { t: 'start', ch: m.ch });
      send(ws, { t: 'joined' });
    } else {
      const room = rooms.get(ws.code);
      if (room) send(room.host === ws ? room.guest : room.host, text);
    }
  });
  ws.on('close', () => {
    if (waiting === ws) waiting = null;
    const room = rooms.get(ws.code);
    if (!room) return;
    send(room.host === ws ? room.guest : room.host, { t: 'bye' });
    rooms.delete(ws.code);
  });
});

setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(process.env.PORT || 3000, () => console.log('Rift server ready'));
