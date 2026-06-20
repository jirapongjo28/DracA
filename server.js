// Dracula vs Van Helsing — relay server
// Plain WebSocket relay: two clients join the same room code,
// then any message one sends gets forwarded to the other.
// The server does NOT know game rules — it's a dumb pipe.

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;

// ---- Static file server ----
const MIME = {
  '.html': 'text/html',
  '.js': 'text/javascript',
  '.css': 'text/css',
  '.json': 'application/json',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
};

const server = http.createServer((req, res) => {
  let reqPath = req.url.split('?')[0];
  if (reqPath === '/') reqPath = '/index.html';
  const filePath = path.join(__dirname, 'public', reqPath);

  // prevent path traversal
  if (!filePath.startsWith(path.join(__dirname, 'public'))) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath);
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---- WebSocket relay ----
const wss = new WebSocket.Server({ server });

// rooms: Map<roomCode, Set<ws>>
const rooms = new Map();

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

wss.on('connection', (ws) => {
  ws.roomCode = null;
  ws.playerId = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch (e) {
      return;
    }

    if (msg.type === 'join') {
      const code = String(msg.room || '').trim().toUpperCase();
      if (!code || code.length < 3) {
        ws.send(JSON.stringify({ type: 'error', message: 'Invalid room code' }));
        return;
      }

      if (!rooms.has(code)) {
        rooms.set(code, new Set());
      }
      const room = rooms.get(code);

      if (room.size >= 2) {
        ws.send(JSON.stringify({ type: 'error', message: 'Room is full' }));
        return;
      }

      ws.roomCode = code;
      ws.playerId = room.size === 0 ? 'host' : 'guest';
      room.add(ws);

      log(`Player joined room ${code} as ${ws.playerId}. Room size: ${room.size}`);

      ws.send(JSON.stringify({ type: 'joined', role: ws.playerId, roomSize: room.size }));

      // notify the other player if present
      for (const peer of room) {
        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
          peer.send(JSON.stringify({ type: 'peer-joined' }));
          ws.send(JSON.stringify({ type: 'peer-joined' })); // tell new joiner peer is already there
        }
      }
      return;
    }

    if (msg.type === 'relay') {
      if (!ws.roomCode || !rooms.has(ws.roomCode)) return;
      const room = rooms.get(ws.roomCode);
      for (const peer of room) {
        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
          peer.send(JSON.stringify({ type: 'relay', data: msg.data, from: ws.playerId }));
        }
      }
      return;
    }
  });

  ws.on('close', () => {
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      const room = rooms.get(ws.roomCode);
      room.delete(ws);
      for (const peer of room) {
        if (peer.readyState === WebSocket.OPEN) {
          peer.send(JSON.stringify({ type: 'peer-left' }));
        }
      }
      if (room.size === 0) {
        rooms.delete(ws.roomCode);
        log(`Room ${ws.roomCode} closed (empty)`);
      }
    }
  });
});

server.listen(PORT, () => {
  log(`Server listening on port ${PORT}`);
});
