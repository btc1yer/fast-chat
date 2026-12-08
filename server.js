const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('public'));

const users = new Map();
const socketToUser = new WeakMap();
const rooms = new Map();

function normalizeUsername(raw) {
  return String(raw || '').trim().toLowerCase();
}

function makeDirectRoom(u1, u2) {
  const a = normalizeUsername(u1);
  const b = normalizeUsername(u2);
  return 'dm:' + [a, b].sort().join('__');
}

function joinRoom(ws, rawRoom) {
  const room = String(rawRoom || '').trim();
  if (ws.room && rooms.has(ws.room)) {
    rooms.get(ws.room).delete(ws);
    if (rooms.get(ws.room).size === 0) rooms.delete(ws.room);
  }
  ws.room = room;
  if (!room) return;
  if (!rooms.has(room)) rooms.set(room, new Set());
  rooms.get(room).add(ws);
}

function deliverToTarget(senderWs, sender, target, dmRoom, payloadObj) {
  const msgStr = JSON.stringify(payloadObj);
  let delivered = false;

  wss.clients.forEach((client) => {
    if (client !== senderWs && client.readyState === WebSocket.OPEN) {
      if (client.username === target || client.room === dmRoom) {
        client.send(msgStr);
        delivered = true;
      }
    }
  });

  if (!delivered && senderWs && senderWs.readyState === WebSocket.OPEN && payloadObj.type === 'dm') {
    senderWs.send(JSON.stringify({
      type: 'dm_status',
      to: target,
      delivered: false
    }));
  }
}

wss.on('connection', (ws) => {
  ws.room = '';
  ws.username = '';

  ws.on('message', (data) => {
    let payload;
    try {
      payload = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (payload.type === 'register') {
      const username = normalizeUsername(payload.username);
      const email = String(payload.email || '').trim().toLowerCase();
      if (!username || !email) {
        ws.send(JSON.stringify({ type: 'register_result', ok: false, error: 'أدخل اسم المستخدم والبريد الإلكتروني' }));
        return;
      }
      const existing = users.get(username);
      if (existing && existing.email && existing.email !== email) {
        ws.send(JSON.stringify({ type: 'register_result', ok: false, error: 'اسم المستخدم مسجل ببريد آخر' }));
        return;
      }
      users.set(username, { username, email, online: true });
      ws.username = username;
      socketToUser.set(ws, username);
      ws.send(JSON.stringify({ type: 'register_result', ok: true, username, email }));
      return;
    }

    if (payload.type === 'search_users') {
      const q = normalizeUsername(payload.query);
      const results = [];
      users.forEach((u) => {
        if (!q || u.username.includes(q) || (u.email && u.email.includes(q))) {
          results.push({ username: u.username, email: u.email, online: !!u.online });
        }
      });
      ws.send(JSON.stringify({ type: 'search_results', users: results.slice(0, 20) }));
      return;
    }

    if (payload.type === 'dm') {
      const sender = ws.username || normalizeUsername(payload.from);
      const target = normalizeUsername(payload.to);
      if (!sender || !target || !payload.text) return;
      if (!ws.username) ws.username = sender;

      const dmRoom = makeDirectRoom(sender, target);
      deliverToTarget(ws, sender, target, dmRoom, {
        type: 'dm',
        from: sender,
        to: target,
        room: dmRoom,
        text: payload.text
      });
      return;
    }

    if (payload.type === 'join') {
      joinRoom(ws, payload.room);
      return;
    }

    if (!ws.room || !rooms.has(ws.room)) return;
    const peers = rooms.get(ws.room);
    const out = JSON.stringify({ ...payload, from: ws.username || payload.from, room: ws.room });
    peers.forEach((client) => {
      if (client !== ws && client.readyState === WebSocket.OPEN) client.send(out);
    });
  });

  ws.on('close', () => {
    const uname = ws.username || socketToUser.get(ws);
    if (uname && users.has(uname)) {
      users.set(uname, { ...users.get(uname), online: false });
    }
    joinRoom(ws, '');
  });
});

server.listen(process.env.PORT || 3000, () => {
  console.log('التطبيق يعمل الآن على المنفذ:', process.env.PORT || 3000);
});
