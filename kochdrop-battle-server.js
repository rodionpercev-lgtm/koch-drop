/**
 * KOCH DROP — WebSocket battle lobby server
 *
 * Prototype server for room creation, joining, leaving and relaying battle
 * state. Run with: npm install && npm start
 *
 * IMPORTANT:
 * This is a lobby/synchronization prototype, not a secure game economy.
 * Do not use client-submitted drops or totals as authoritative prize results.
 * For public use, move case selection, random drops, scoring and virtual
 * inventory awards fully onto this server.
 */

"use strict";

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 3000);
const MAX_PLAYERS = 4;
const MAX_ROUNDS = 20;
const rooms = new Map();
const clients = new Map();

function makeCode() {
  const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 6; i++) {
    code += alphabet[crypto.randomInt(0, alphabet.length)];
  }
  return rooms.has(code) ? makeCode() : code;
}

function send(ws, type, payload = {}) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type, ...payload }));
  }
}

function publicRoom(room) {
  return {
    code: room.code,
    hostId: room.hostId,
    status: room.status,
    rounds: room.rounds,
    caseId: room.caseId,
    players: [...room.players.values()].map((p) => ({
      id: p.id,
      name: p.name,
      isHost: p.id === room.hostId,
      connected: p.connected
    }))
  };
}

function broadcast(room, type, payload = {}) {
  const message = { type, ...payload, room: publicRoom(room) };
  const encoded = JSON.stringify(message);
  for (const player of room.players.values()) {
    if (player.ws && player.ws.readyState === WebSocket.OPEN) {
      player.ws.send(encoded);
    }
  }
}

function removePlayer(ws) {
  const session = clients.get(ws);
  if (!session) return;
  clients.delete(ws);

  const room = rooms.get(session.roomCode);
  if (!room) return;

  room.players.delete(session.playerId);

  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }

  if (room.hostId === session.playerId) {
    room.hostId = room.players.keys().next().value;
  }

  broadcast(room, "room-updated");
}

function safeName(value) {
  const name = String(value || "Игрок").trim().slice(0, 20);
  return name || "Игрок";
}

function handleCreate(ws, message) {
  const code = makeCode();
  const playerId = crypto.randomUUID();
  const requestedRounds = Number(message.rounds || 20);
  const rounds = [1, 3, 5, 20].includes(requestedRounds) ? requestedRounds : 20;

  const room = {
    code,
    hostId: playerId,
    status: "waiting",
    rounds,
    caseId: message.caseId || message.case || null,
    players: new Map()
  };

  room.players.set(playerId, {
    id: playerId,
    name: safeName(message.name || message.playerName),
    ws,
    connected: true
  });

  rooms.set(code, room);
  clients.set(ws, { roomCode: code, playerId });

  send(ws, "room-created", {
    code,
    playerId,
    room: publicRoom(room)
  });
  broadcast(room, "room-updated");
}

function handleJoin(ws, message) {
  const code = String(message.code || message.roomCode || "").trim().toUpperCase();
  const room = rooms.get(code);

  if (!room) {
    send(ws, "error", { message: "Комната не найдена" });
    return;
  }
  if (room.status !== "waiting") {
    send(ws, "error", { message: "Баттл уже начался" });
    return;
  }
  if (room.players.size >= MAX_PLAYERS) {
    send(ws, "error", { message: "Комната заполнена" });
    return;
  }

  const playerId = crypto.randomUUID();
  room.players.set(playerId, {
    id: playerId,
    name: safeName(message.name || message.playerName),
    ws,
    connected: true
  });
  clients.set(ws, { roomCode: code, playerId });

  send(ws, "room-joined", {
    code,
    playerId,
    room: publicRoom(room)
  });
  broadcast(room, "room-updated");
}

function handleStart(ws) {
  const session = clients.get(ws);
  if (!session) return send(ws, "error", { message: "Сначала войдите в комнату" });
  const room = rooms.get(session.roomCode);
  if (!room) return send(ws, "error", { message: "Комната не найдена" });
  if (room.hostId !== session.playerId) {
    return send(ws, "error", { message: "Начать баттл может только хост" });
  }
  if (room.status !== "waiting") {
    return send(ws, "error", { message: "Баттл уже запущен" });
  }
  if (room.players.size < 2) {
    return send(ws, "error", { message: "Нужно минимум два игрока" });
  }

  room.status = "playing";
  broadcast(room, "battle-started", { rounds: room.rounds });
}

function handleBattleResult(ws, message) {
  const session = clients.get(ws);
  if (!session) return send(ws, "error", { message: "Вы не в комнате" });
  const room = rooms.get(session.roomCode);
  if (!room) return send(ws, "error", { message: "Комната не найдена" });
  if (room.hostId !== session.playerId) {
    return send(ws, "error", { message: "Результат может отправить только хост" });
  }

  // This only relays the result for demo synchronization.
  // Never treat client-provided totals or drops as secure prize data.
  room.status = "finished";
  broadcast(room, "battle-result", {
    result: message.result || null,
    winnerId: message.winnerId || null,
    demoOnly: true
  });
}

function handleMessage(ws, raw) {
  let message;
  try {
    message = JSON.parse(raw.toString());
  } catch {
    return send(ws, "error", { message: "Некорректный JSON" });
  }

  const type = String(message.type || message.action || "").toLowerCase();

  switch (type) {
    case "create":
    case "battle-create":
    case "create-room":
      return handleCreate(ws, message);

    case "join":
    case "battle-join":
    case "join-room":
      return handleJoin(ws, message);

    case "start":
    case "battle-start":
      return handleStart(ws);

    case "battle-result":
    case "result":
      return handleBattleResult(ws, message);

    case "leave":
    case "battle-leave":
      removePlayer(ws);
      send(ws, "left");
      return;

    case "ping":
      return send(ws, "pong", { time: Date.now() });

    default:
      return send(ws, "error", { message: `Неизвестное действие: ${type || "empty"}` });
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({
      ok: true,
      service: "KOCH DROP battle server",
      rooms: rooms.size,
      maxPlayers: MAX_PLAYERS,
      maxRounds: MAX_ROUNDS
    }));
    return;
  }
  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  send(ws, "connected", { message: "KOCH DROP server connected" });

  ws.on("message", (raw) => handleMessage(ws, raw));
  ws.on("close", () => removePlayer(ws));
  ws.on("error", () => removePlayer(ws));
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`KOCH DROP battle server listening on port ${PORT}`);
});
