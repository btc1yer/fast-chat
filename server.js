const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('public'));

// خريطة الغرف: كل رمز غرفة يحتفظ بمجموعة المتصلين فيه
const rooms = new Map();

function joinRoom(ws, rawRoom) {
  const room = String(rawRoom || '').trim();

  if (ws.room && rooms.has(ws.room)) {
    rooms.get(ws.room).delete(ws);
    if (rooms.get(ws.room).size === 0) {
      rooms.delete(ws.room);
    }
  }

  ws.room = room;
  if (!room) return;

  if (!rooms.has(room)) {
    rooms.set(room, new Set());
  }
  rooms.get(room).add(ws);
}

wss.on('connection', (ws) => {
  ws.room = '';

  ws.on('message', (data) => {
    let payload;
    try {
      payload = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (payload.type === 'join') {
      joinRoom(ws, payload.room);
      return;
    }

    if (!ws.room || !rooms.has(ws.room)) return;

    const peers = rooms.get(ws.room);
    const out = JSON.stringify({ ...payload, room: ws.room });

    peers.forEach((client) => {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(out);
      }
    });
  });

  ws.on('close', () => {
    joinRoom(ws, '');
  });
});

server.listen(process.env.PORT || 3000, () => {
  console.log('التطبيق يعمل الآن على المنفذ:', process.env.PORT || 3000);
});
