// server.js — Athi Meet Signaling Server
// Deploy to: Render.com (free tier) or Railway.app
//
// 1. Create new Web Service on Render
// 2. Connect your GitHub repo containing this file
// 3. Build Command: npm install
// 4. Start Command: node server.js
// 5. Copy the wss:// URL → paste into index.html WS_URL

const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const wss  = new WebSocketServer({ port: PORT });

// rooms → Map<roomId, Map<peerId, { ws, name }>>
const rooms = new Map();

function broadcast(roomId, senderId, msg) {
  const room = rooms.get(roomId);
  if (!room) return;
  const raw = JSON.stringify(msg);
  room.forEach(({ ws }, id) => {
    if (id !== senderId && ws.readyState === 1) ws.send(raw);
  });
}

function broadcastTo(targetId, roomId, msg) {
  const room = rooms.get(roomId);
  if (!room) return;
  const peer = room.get(targetId);
  if (peer && peer.ws.readyState === 1) peer.ws.send(JSON.stringify(msg));
}

wss.on('connection', (ws) => {
  let myRoom = null;
  let myId   = null;

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }

    if (msg.type === 'join') {
      myId   = msg.peerId;
      myRoom = msg.roomId;

      if (!rooms.has(myRoom)) rooms.set(myRoom, new Map());
      const room = rooms.get(myRoom);

      // Send existing peers list to new joiner
      const existing = [...room.entries()].map(([id, p]) => ({ id, name: p.name }));
      ws.send(JSON.stringify({ type: 'peers', peers: existing }));

      // Add joiner to room
      room.set(myId, { ws, name: msg.name });

      console.log(`[${myRoom}] ${msg.name} (${myId}) joined — ${room.size} total`);
    }

    else if (msg.type === 'offer' || msg.type === 'answer') {
      broadcastTo(msg.to, myRoom, { ...msg, from: myId });
    }

    else if (msg.type === 'ice') {
      broadcastTo(msg.to, myRoom, { type: 'ice', from: myId, candidate: msg.candidate });
    }

    else if (msg.type === 'mute') {
      broadcast(myRoom, myId, { type: 'mute', from: myId, audioMuted: msg.audioMuted });
    }

    else if (msg.type === 'leave') {
      handleLeave();
    }
  });

  ws.on('close', handleLeave);

  function handleLeave() {
    if (!myRoom || !myId) return;
    const room = rooms.get(myRoom);
    if (room) {
      room.delete(myId);
      broadcast(myRoom, myId, { type: 'leave', from: myId });
      if (room.size === 0) rooms.delete(myRoom);
    }
    console.log(`[${myRoom}] ${myId} left`);
    myRoom = null; myId = null;
  }
});

console.log(`Athi Meet signaling server running on port ${PORT}`);
