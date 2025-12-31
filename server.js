const http = require('http');
const WebSocket = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('OK');
});
const wss = new WebSocket.Server({ server });

let waiting = null;           // 当前等待配对的连接
const peers = new Map();      // ws -> 对方ws

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch {}
  }
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  // 进入匹配
  if (waiting && waiting.readyState === WebSocket.OPEN) {
    peers.set(ws, waiting);
    peers.set(waiting, ws);
    safeSend(waiting, { type: 'status', msg: '已匹配到对方，开始聊天' });
    safeSend(ws, { type: 'status', msg: '已匹配到对方，开始聊天' });
    waiting = null;
  } else {
    waiting = ws;
    safeSend(ws, { type: 'status', msg: '等待另一位加入...' });
  }

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    const peer = peers.get(ws);
    if (!peer || peer.readyState !== WebSocket.OPEN) {
      safeSend(ws, { type: 'status', msg: '暂未匹配到对方' });
      return;
    }
    const text = String(msg.text || '').slice(0, 280); // 限长
    if (!text) return;
    safeSend(peer, { type: 'chat', text, ts: Date.now() });
  });

  ws.on('close', () => {
    if (waiting === ws) waiting = null;
    const peer = peers.get(ws);
    if (peer) {
      peers.delete(peer);
      peers.delete(ws);
      if (peer.readyState === WebSocket.OPEN) {
        safeSend(peer, { type: 'status', msg: '对方离开，等待新的加入...' });
        // 让对方回到等待队列或立即与已有等待者匹配
        if (!waiting || waiting === peer || waiting.readyState !== WebSocket.OPEN) {
          waiting = peer;
        } else {
          const old = waiting;
          waiting = null;
          peers.set(peer, old);
          peers.set(old, peer);
          safeSend(old, { type: 'status', msg: '已匹配到对方，开始聊天' });
          safeSend(peer, { type: 'status', msg: '已匹配到对方，开始聊天' });
        }
      }
    }
  });
});

// 心跳保活
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { try { ws.terminate(); } catch {} ; continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30000);

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => console.log('WS server on', PORT));