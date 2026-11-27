
'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const MAX_ROOMS = 100;
const MAX_PLAYERS = 4;

const rooms = new Map();
let nextRoom = 1000;

const clean = (v, max = 20) =>
  String(v || '')
    .replace(/[^\w -]/g, '')
    .trim()
    .slice(0, max) || 'PLAYER';

const safeSend = (ws, obj) => {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
};

function roomSummary(r) {
  return {
    id: r.id,
    name: r.name,
    host: r.players.get(r.hostId)?.name || 'HOST',
    count: r.players.size,
    limit: r.limit,
    cfg: r.cfg,
    started: r.started
  };
}

function roomList() {
  return [...rooms.values()]
    .filter(r => !r.started)
    .map(roomSummary);
}

function broadcastLists() {
  const msg = { type: 'rooms', rooms: roomList() };
  for (const ws of wss.clients) safeSend(ws, msg);
}

function roster(r) {
  return {
    type: 'roster',
    players: [...r.players.values()].map(p => ({
      id: p.id,
      name: p.name,
      team: p.team || 0
    })),
    cfg: r.cfg
  };
}

function sendRoster(r) {
  const m = roster(r);
  for (const p of r.players.values()) safeSend(p.ws, m);
}

function leave(ws, announce = true) {
  const meta = ws.meta;
  if (!meta) return;

  ws.meta = null;

  const r = rooms.get(meta.roomId);
  if (!r) return;

  const p = r.players.get(meta.playerId);
  r.players.delete(meta.playerId);

  if (r.hostId === meta.playerId) {
    for (const q of r.players.values()) {
      safeSend(q.ws, {
        type: 'closed',
        message: 'Room host disconnected'
      });
    }
    rooms.delete(r.id);
  } else {
    if (announce) {
      for (const q of r.players.values()) {
        safeSend(q.ws, {
          type: 'left',
          id: meta.playerId,
          players: [...r.players.values()].map(x => ({
            id: x.id,
            name: x.name,
            team: x.team || 0
          }))
        });
      }
    }

    if (r.players.size === 0) rooms.delete(r.id);
    else if (!r.started) sendRoster(r);
  }

  if (p) p.ws.meta = null;
  broadcastLists();
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, {
      'content-type': 'application/json'
    });

    res.end(JSON.stringify({
      ok: true,
      service: 'zenox-gun-striker',
      rooms: rooms.size
    }));

    return;
  }

  res.writeHead(200, {
    'content-type': 'text/plain'
  });

  res.end('ZENOX GUN STRIKER WebSocket server is running.');
});

const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024
});

wss.on('connection', ws => {
  ws.meta = null;

  ws.on('message', buf => {
    let m;

    try {
      m = JSON.parse(buf.toString());
    } catch (e) {
      safeSend(ws, {
        type: 'error',
        message: 'Invalid message'
      });
      return;
    }

    if (!m || typeof m.type !== 'string') return;

    if (m.type === 'list') {
      safeSend(ws, {
        type: 'rooms',
        rooms: roomList()
      });
      return;
    }

    if (m.type === 'create') {
      if (ws.meta) {
        safeSend(ws, {
          type: 'error',
          message: 'Leave your current room first'
        });
        return;
      }

      if (rooms.size >= MAX_ROOMS) {
        safeSend(ws, {
          type: 'error',
          message: 'Server room limit reached'
        });
        return;
      }

      const cfg = m.cfg || {};
      const id = String(++nextRoom);

      const room = {
        id,
        name: clean(m.roomName || `${clean(m.name)}'S ROOM`, 28),
        hostId: 0,
        nextPlayerId: 1,
        players: new Map(),
        limit: Math.min(
          MAX_PLAYERS,
          Math.max(2, Number(m.limit) || MAX_PLAYERS)
        ),
        cfg: {
          mode: cfg.mode === 'ffa' ? 'ffa' : 'tdm',
          map: clean(cfg.map || 'arena', 24),
          room: ''
        },
        started: false
      };

      room.cfg.room = room.name;

      const player = {
        id: 0,
        name: clean(m.name, 12),
        ws,
        team: 0
      };

      room.players.set(0, player);
      rooms.set(id, room);

      ws.meta = {
        roomId: id,
        playerId: 0
      };

      safeSend(ws, {
        type: 'created',
        id: 0,
        room: roomSummary(room),
        cfg: room.cfg,
        players: [{
          id: 0,
          name: player.name,
          team: 0
        }]
      });

      broadcastLists();
      return;
    }

    if (m.type === 'join') {
      if (ws.meta) {
        safeSend(ws, {
          type: 'error',
          message: 'Leave your current room first'
        });
        return;
      }

      const r = rooms.get(String(m.roomId));

      if (!r || r.started) {
        safeSend(ws, {
          type: 'error',
          message: 'Room is no longer available'
        });
        return;
      }

      if (r.players.size >= r.limit) {
        safeSend(ws, {
          type: 'error',
          message: 'Room is full'
        });
        return;
      }

      const id = r.nextPlayerId++;

      const p = {
        id,
        name: clean(m.name, 12),
        ws,
        team: 0
      };

      r.players.set(id, p);

      ws.meta = {
        roomId: r.id,
        playerId: id
      };

      safeSend(ws, {
        type: 'joined',
        id,
        room: roomSummary(r),
        cfg: r.cfg,
        players: [...r.players.values()].map(x => ({
          id: x.id,
          name: x.name,
          team: x.team || 0
        }))
      });

      sendRoster(r);
      broadcastLists();
      return;
    }

    if (m.type === 'leave') {
      leave(ws);
      return;
    }

    if (m.type === 'start') {
      const meta = ws.meta;
      const r = meta && rooms.get(meta.roomId);

      if (!r || meta.playerId !== r.hostId) {
        safeSend(ws, {
          type: 'error',
          message: 'Only the room host can start'
        });
        return;
      }

      if (r.players.size < 2) {
        safeSend(ws, {
          type: 'error',
          message: 'At least 2 players are required'
        });
        return;
      }

      r.started = true;

      let i = 0;
      for (const p of r.players.values()) {
        p.team = i++ % 2;
      }

      const msg = {
        type: 'started',
        cfg: r.cfg,
        players: [...r.players.values()].map(p => ({
          id: p.id,
          name: p.name,
          team: p.team
        }))
      };

      for (const p of r.players.values()) {
        safeSend(p.ws, msg);
      }

      broadcastLists();
      return;
    }

    if (m.type === 'game') {
      const meta = ws.meta;
      const r = meta && rooms.get(meta.roomId);

      if (!r || !r.started ||
          !m.message ||
          typeof m.message !== 'object') return;

      const msg = m.message;

      if (!['s', 'f', 'h', 'k', 'sc', 'end', 'left'].includes(msg.t)) {
        return;
      }

      const from = meta.playerId;

      if (msg.to != null) {
        const target = r.players.get(Number(msg.to));

        if (target && target.id !== from) {
          safeSend(target.ws, {
            type: 'game',
            from,
            message: msg
          });
        }
        return;
      }

      for (const p of r.players.values()) {
        if (p.id !== from) {
          safeSend(p.ws, {
            type: 'game',
            from,
            message: msg
          });
        }
      }
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`ZENOX server listening on ${PORT}`);
});

