const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static('public'));

wss.on('connection', (ws) => {
  ws.on('message', (data) => {
    // إعادة إرسال الرسالة أو إشارة المكالمة لجميع المتصلين فوراً
    wss.clients.forEach((client) => {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(data.toString());
      }
    });
  });
});

server.listen(process.env.PORT || 3000, () => {
  console.log('التطبيق يعمل الآن على الرابط: http://localhost:process.env.PORT || 3000');
});


