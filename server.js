const express = require('express');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('public'));

const dataDir = process.env.DATA_DIR || path.join(__dirname, 'data');
fs.mkdirSync(dataDir, { recursive: true });
const dbFile = path.join(dataDir, 'users-db.json');

const users = new Map();
const resetCodes = new Map();
const socketToUser = new WeakMap();
const rooms = new Map();

function loadDatabase() {
  try {
    if (!fs.existsSync(dbFile)) return;
    const raw = JSON.parse(fs.readFileSync(dbFile, 'utf8'));
    if (Array.isArray(raw.users)) {
      raw.users.forEach((u) => {
        if (u && u.username) {
          users.set(u.username, { ...u, online: false });
        }
      });
    }
    if (Array.isArray(raw.resetCodes)) {
      raw.resetCodes.forEach(([k, v]) => {
        if (k && v && v.expiresAt > Date.now()) {
          resetCodes.set(k, v);
        }
      });
    }
  } catch (err) {
    console.error('تعذر قراءة ملف قاعدة البيانات:', err.message);
  }
}

function saveDatabase() {
  try {
    const payload = {
      users: Array.from(users.values()).map(({ online, ...rest }) => rest),
      resetCodes: Array.from(resetCodes.entries()).filter(([, v]) => v && v.expiresAt > Date.now())
    };
    const tmpFile = dbFile + '.tmp';
    fs.writeFileSync(tmpFile, JSON.stringify(payload, null, 2), 'utf8');
    fs.renameSync(tmpFile, dbFile);
  } catch (err) {
    console.error('تعذر حفظ ملف قاعدة البيانات:', err.message);
  }
}

loadDatabase();

function normalizeUsername(raw) {
  return String(raw || '').trim().toLowerCase();
}

function normalizeEmail(raw) {
  return String(raw || '').trim().toLowerCase();
}

function findUserByEmail(email) {
  let found = null;
  users.forEach((u) => {
    if (!found && normalizeEmail(u.email) === email) {
      found = u;
    }
  });
  return found;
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

  ws.on('message', async (data) => {
    let payload;
    try {
      payload = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (payload.type === 'login') {
      const username = normalizeUsername(payload.username);
      const password = String(payload.password || '');
      if (!username || !password) {
        ws.send(JSON.stringify({ type: 'auth_result', ok: false, error: 'أدخل اسم المستخدم وكلمة المرور' }));
        return;
      }

      const existing = users.get(username);
      if (!existing) {
        ws.send(JSON.stringify({ type: 'auth_result', ok: false, error: 'الحساب غير موجود، انتقل إلى إنشاء حساب أولاً' }));
        return;
      }

      if (existing.password !== password) {
        ws.send(JSON.stringify({ type: 'auth_result', ok: false, error: 'كلمة المرور غير صحيحة' }));
        return;
      }

      users.set(username, { ...existing, online: true });
      saveDatabase();
      ws.username = username;
      socketToUser.set(ws, username);
      ws.send(JSON.stringify({ type: 'auth_result', ok: true, username, email: existing.email || '', password }));
      return;
    }

    if (payload.type === 'register') {
      const username = normalizeUsername(payload.username);
      const password = String(payload.password || '');
      const email = normalizeEmail(payload.email);

      if (!username || !password || !email) {
        ws.send(JSON.stringify({ type: 'auth_result', ok: false, error: 'أدخل اسم المستخدم وكلمة المرور والبريد الإلكتروني' }));
        return;
      }

      if (users.has(username)) {
        ws.send(JSON.stringify({ type: 'auth_result', ok: false, error: 'اسم المستخدم مسجل مسبقاً، استخدم صفحة تسجيل الدخول' }));
        return;
      }

      users.set(username, { username, email, password, online: true });
      saveDatabase();
      ws.username = username;
      socketToUser.set(ws, username);
      ws.send(JSON.stringify({ type: 'auth_result', ok: true, username, email, password }));
      return;
    }

    if (payload.type === 'send_reset_code') {
      const email = normalizeEmail(payload.email);
      if (!email) {
        ws.send(JSON.stringify({ type: 'reset_code_sent', ok: false, error: 'أدخل البريد الإلكتروني أولاً' }));
        return;
      }

      const found = findUserByEmail(email);
      if (!found) {
        ws.send(JSON.stringify({ type: 'reset_code_sent', ok: false, error: 'لم يتم العثور على حساب مرتبط بهذا البريد الإلكتروني' }));
        return;
      }

      const code = String(crypto.randomInt(100000, 999999));
      resetCodes.set(email, {
        email,
        username: found.username,
        code,
        expiresAt: Date.now() + 10 * 60 * 1000
      });
      saveDatabase();

      const mailInfo = await sendVerificationEmail(email, code, found.username);
      ws.send(JSON.stringify({
        type: 'reset_code_sent',
        ok: true,
        email,
        username: found.username,
        sentByEmail: mailInfo.sentByEmail,
        previewCode: mailInfo.previewCode
      }));
      return;
    }

    if (payload.type === 'verify_reset_code') {
      const email = normalizeEmail(payload.email);
      const code = String(payload.code || '').trim();
      const entry = resetCodes.get(email);

      if (!entry || entry.expiresAt < Date.now()) {
        ws.send(JSON.stringify({ type: 'verify_code_result', ok: false, error: 'انتهت صلاحية الرمز أو لم يُطلب رمز لهذا البريد' }));
        return;
      }

      if (entry.code !== code) {
        ws.send(JSON.stringify({ type: 'verify_code_result', ok: false, error: 'رمز التحقق غير صحيح' }));
        return;
      }

      ws.send(JSON.stringify({ type: 'verify_code_result', ok: true, email, username: entry.username }));
      return;
    }

    if (payload.type === 'set_new_password') {
      const email = normalizeEmail(payload.email);
      const code = String(payload.code || '').trim();
      const newPassword = String(payload.newPassword || '');
      const entry = resetCodes.get(email);

      if (!entry || entry.expiresAt < Date.now() || entry.code !== code) {
        ws.send(JSON.stringify({ type: 'new_password_result', ok: false, error: 'الرمز غير صالح أو منتهي الصلاحية، أعد طلب رمز جديد' }));
        return;
      }

      if (!newPassword || newPassword.length < 3) {
        ws.send(JSON.stringify({ type: 'new_password_result', ok: false, error: 'أدخل كلمة مرور جديدة صالحة' }));
        return;
      }

      const targetUser = users.get(entry.username);
      if (!targetUser) {
        ws.send(JSON.stringify({ type: 'new_password_result', ok: false, error: 'الحساب غير موجود' }));
        return;
      }

      users.set(entry.username, { ...targetUser, password: newPassword });
      resetCodes.delete(email);
      saveDatabase();
      ws.send(JSON.stringify({ type: 'new_password_result', ok: true, username: entry.username }));
      return;
    }

    if (payload.type === 'logout') {
      const uname = ws.username || socketToUser.get(ws);
      if (uname && users.has(uname)) {
        users.set(uname, { ...users.get(uname), online: false });
        saveDatabase();
      }
      ws.username = '';
      joinRoom(ws, '');
      ws.send(JSON.stringify({ type: 'logout_result', ok: true }));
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
      saveDatabase();
    }
    joinRoom(ws, '');
  });
});

server.listen(process.env.PORT || 3000, () => {
  console.log('التطبيق يعمل الآن على المنفذ:', process.env.PORT || 3000);
});




let nodemailerLib = null;
try {
  nodemailerLib = require("nodemailer");
} catch (e) {
  console.error("NODEMAILER_LOAD_ERROR:", e && e.message ? e.message : e);
}

async function sendVerificationEmail(toEmail, codeDigits) {
  if (!nodemailerLib || typeof nodemailerLib.createTransport !== "function") {
    console.error("SMTP_SEND_ERROR: nodemailer module is not available");
    return { sent: false, error: "nodemailer module is not available" };
  }
  try {
    const transporter = nodemailerLib.createTransport({
      host: process.env.SMTP_HOST || "smtp.gmail.com",
      port: Number(process.env.SMTP_PORT || 587),
      secure: String(process.env.SMTP_SECURE || "false") === "true",
      connectionTimeout: 8000,
      greetingTimeout: 8000,
      socketTimeout: 10000,
      auth: {
        user: process.env.SMTP_USER || "bitcoin.ibb@gmail.com",
        pass: (process.env.SMTP_PASS || "eexq zfsp pmxd ceso").replace(/\s+/g, "")
      }
    });
    const fromAddr = process.env.SMTP_FROM || process.env.SMTP_USER || "bitcoin.ibb@gmail.com";
    await transporter.sendMail({
      from: fromAddr,
      to: toEmail,
      subject: "رمز التحقق - Fast Chat",
      text: "رمز التحقق الخاص بك هو: " + codeDigits
    });
    console.log("SMTP_SENT_OK:", toEmail);
    return { sent: true };
  } catch (err) {
    const msg = err && err.message ? err.message : String(err);
    console.error("SMTP_SEND_ERROR:", msg);
    return { sent: false, error: msg };
  }
}
