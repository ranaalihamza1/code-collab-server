/**
 * Real-Time Code Collaboration Server
 * 
 * Implements TCP/UDP-like networking concepts:
 * - TCP: Reliable delivery for critical operations (JOIN, AUTH, SYNC)
 * - UDP: Fast delivery for real-time code changes
 * 
 * Features:
 * - Packet-based communication with headers and checksums
 * - Authentication key system for secure room access
 * - Retransmission for lost TCP packets
 * - Network statistics tracking
 */

const express = require("express");
const app = express();
const http = require("http");
const { Server } = require("socket.io");
const ACTIONS = require("./Actions");
const NetworkProtocol = require("./NetworkProtocol");
const cors = require("cors");
const axios = require("axios");
const crypto = require("crypto");
const server = http.createServer(app);
require("dotenv").config();

// Initialize network protocol handler
const networkProtocol = new NetworkProtocol();

// Language configuration for code compilation
const languageConfig = {
  python3: { versionIndex: "3" },
  java: { versionIndex: "3" },
  cpp: { versionIndex: "4" },
  nodejs: { versionIndex: "3" },
  c: { versionIndex: "4" },
  ruby: { versionIndex: "3" },
  go: { versionIndex: "3" },
  scala: { versionIndex: "3" },
  bash: { versionIndex: "3" },
  sql: { versionIndex: "3" },
  pascal: { versionIndex: "2" },
  csharp: { versionIndex: "3" },
  php: { versionIndex: "3" },
  swift: { versionIndex: "3" },
  rust: { versionIndex: "3" },
  r: { versionIndex: "3" },
};

// Enable CORS
app.use(cors());
app.use(express.json());

const io = new Server(server, {
  cors: {
    origin: "*",  // Allow all origins for LAN access
    methods: ["GET", "POST"],
  },
});

// ============================================
// Data Structures for Room & User Management
// ============================================

// Maps socket ID to user info
const userSocketMap = {};

// Maps room ID to room info (including auth key)
const roomInfo = new Map();

// Maps room ID to current code state
const roomCodeState = new Map();

// Maps socket ID to last known sequence number (for UDP ordering)
const lastSequenceNum = new Map();

/**
 * Generate authentication key for a room
 * Format: XXXX-XXXX-XXXX (12 alphanumeric characters)
 */
function generateAuthKey() {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  let key = '';
  for (let i = 0; i < 12; i++) {
    if (i > 0 && i % 4 === 0) key += '-';
    key += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return key;
}

/**
 * Get all connected clients in a room
 */
function getAllConnectedClients(roomId) {
  return Array.from(io.sockets.adapter.rooms.get(roomId) || []).map(
    (socketId) => ({
      socketId,
      username: userSocketMap[socketId]?.username,
      joinedAt: userSocketMap[socketId]?.joinedAt,
    })
  );
}

/**
 * Send TCP packet with acknowledgment tracking
 */
function sendTCPPacket(socket, type, payload, destId, roomId) {
  const packet = networkProtocol.createTCPPacket(
    type,
    payload,
    'server',
    destId,
    roomId
  );
  
  // Register for acknowledgment
  networkProtocol.registerForAck(packet, (retryPacket) => {
    console.log(`[TCP] Retransmitting ${type} to ${destId}`);
    socket.emit(type, retryPacket);
  });
  
  socket.emit(type, packet);
  console.log(`[TCP] Sent ${type} packet to ${destId}, seq: ${packet.header.sequenceNum}`);
  return packet;
}

/**
 * Send UDP packet (no acknowledgment)
 */
function sendUDPPacket(socket, type, payload, destId, roomId) {
  const packet = networkProtocol.createUDPPacket(
    type,
    payload,
    'server',
    destId,
    roomId
  );
  
  socket.emit(type, packet);
  return packet;
}

/**
 * Broadcast TCP packet to all clients in a room
 */
function broadcastTCPPacket(roomId, type, payload, excludeSocketId = null) {
  const clients = getAllConnectedClients(roomId);
  
  clients.forEach(({ socketId }) => {
    if (socketId !== excludeSocketId) {
      const socket = io.sockets.sockets.get(socketId);
      if (socket) {
        sendTCPPacket(socket, type, payload, socketId, roomId);
      }
    }
  });
}

/**
 * Broadcast UDP packet to all clients in a room
 */
function broadcastUDPPacket(roomId, type, payload, excludeSocketId = null) {
  const clients = getAllConnectedClients(roomId);
  
  clients.forEach(({ socketId }) => {
    if (socketId !== excludeSocketId) {
      const socket = io.sockets.sockets.get(socketId);
      if (socket) {
        sendUDPPacket(socket, type, payload, socketId, roomId);
      }
    }
  });
}

// ============================================
// Socket.IO Connection Handling
// ============================================

io.on("connection", (socket) => {
  console.log(`[Connection] New socket connected: ${socket.id}`);

  // ----------------------------------------
  // Authentication Request (TCP - Reliable)
  // ----------------------------------------
  socket.on(ACTIONS.AUTH_REQUEST, (data) => {
    const packet = data;
    const result = networkProtocol.processPacket(packet);
    
    if (!result.valid) {
      console.log(`[AUTH] Invalid packet: ${result.reason}`);
      return;
    }
    
    // Send ACK for TCP packet
    if (result.needsAck) {
      const ackPacket = networkProtocol.createAckPacket(packet, 'server');
      socket.emit(ACTIONS.PACKET_ACK, ackPacket);
    }
    
    const { roomId, authKey, isNewRoom } = packet.payload;
    
    if (isNewRoom) {
      // Create new room with auth key
      const newAuthKey = generateAuthKey();
      roomInfo.set(roomId, {
        authKey: newAuthKey,
        createdAt: Date.now(),
        createdBy: socket.id,
      });
      
      console.log(`[AUTH] New room created: ${roomId}, Auth Key: ${newAuthKey}`);
      
      sendTCPPacket(socket, ACTIONS.AUTH_SUCCESS, {
        roomId,
        authKey: newAuthKey,
        message: "Room created successfully",
      }, socket.id, roomId);
      
    } else {
      // Verify auth key for existing room
      const room = roomInfo.get(roomId);
      
      if (!room) {
        sendTCPPacket(socket, ACTIONS.AUTH_FAILURE, {
          roomId,
          message: "Room does not exist",
        }, socket.id, roomId);
        return;
      }
      
      if (room.authKey !== authKey) {
        console.log(`[AUTH] Invalid auth key for room ${roomId}`);
        sendTCPPacket(socket, ACTIONS.AUTH_FAILURE, {
          roomId,
          message: "Invalid authentication key",
        }, socket.id, roomId);
        return;
      }
      
      console.log(`[AUTH] Auth successful for room ${roomId}`);
      sendTCPPacket(socket, ACTIONS.AUTH_SUCCESS, {
        roomId,
        message: "Authentication successful",
      }, socket.id, roomId);
    }
  });

  // ----------------------------------------
  // Join Room (TCP - Reliable)
  // ----------------------------------------
  socket.on(ACTIONS.JOIN, (data) => {
    // Handle both packet format and legacy format
    let roomId, username;
    
    if (data.header) {
      // Packet format
      const packet = data;
      const result = networkProtocol.processPacket(packet);
      
      if (!result.valid) {
        console.log(`[JOIN] Invalid packet: ${result.reason}`);
        return;
      }
      
      if (result.needsAck) {
        const ackPacket = networkProtocol.createAckPacket(packet, 'server');
        socket.emit(ACTIONS.PACKET_ACK, ackPacket);
      }
      
      roomId = packet.payload.roomId;
      username = packet.payload.username;
    } else {
      // Legacy format
      roomId = data.roomId;
      username = data.username;
    }
    
    // Store user info
    userSocketMap[socket.id] = {
      username,
      roomId,
      joinedAt: Date.now(),
    };
    
    // Initialize sequence tracking
    lastSequenceNum.set(socket.id, 0);
    
    // Join the room
    socket.join(roomId);
    
    const clients = getAllConnectedClients(roomId);
    
    console.log(`[JOIN] ${username} joined room ${roomId}. Total clients: ${clients.length}`);
    
    // Notify all clients (TCP - reliable)
    clients.forEach(({ socketId }) => {
      const clientSocket = io.sockets.sockets.get(socketId);
      if (clientSocket) {
        sendTCPPacket(clientSocket, ACTIONS.JOINED, {
          clients,
          username,
          socketId: socket.id,
          roomId,
          networkStats: networkProtocol.getStats(),
        }, socketId, roomId);
      }
    });
  });

  // ----------------------------------------
  // Code Change (UDP - Fast)
  // ----------------------------------------
  socket.on(ACTIONS.CODE_CHANGE, (data) => {
    let roomId, code, cursorPos;
    
    if (data.header) {
      // Packet format
      const packet = data;
      const result = networkProtocol.processPacket(packet);
      
      if (!result.valid) {
        // For UDP, we might still want to process out-of-order packets
        if (result.reason === 'duplicate') {
          return; // Skip duplicates
        }
        console.log(`[CODE] Packet issue: ${result.reason}`);
      }
      
      // Check sequence number for ordering
      const lastSeq = lastSequenceNum.get(socket.id) || 0;
      if (packet.header.sequenceNum < lastSeq) {
        // Old packet arrived late, could be dropped for strict ordering
        console.log(`[CODE] Out of order packet: ${packet.header.sequenceNum} < ${lastSeq}`);
        networkProtocol.stats.udpPacketsDropped++;
        // Still process it for collaborative editing (relaxed ordering)
      }
      lastSequenceNum.set(socket.id, Math.max(lastSeq, packet.header.sequenceNum));
      
      roomId = packet.payload.roomId;
      code = packet.payload.code;
      cursorPos = packet.payload.cursorPos;
    } else {
      // Legacy format
      roomId = data.roomId;
      code = data.code;
    }
    
    // Store current code state
    roomCodeState.set(roomId, code);
    
    // Broadcast to all other clients (UDP - fast, no ACK)
    socket.in(roomId).emit(ACTIONS.CODE_CHANGE, 
      networkProtocol.createUDPPacket(
        ACTIONS.CODE_CHANGE,
        { code, cursorPos, senderId: socket.id },
        'server',
        'broadcast',
        roomId
      )
    );
  });

  // ----------------------------------------
  // Sync Code (TCP - Reliable)
  // ----------------------------------------
  socket.on(ACTIONS.SYNC_CODE, (data) => {
    let socketId, code;
    
    if (data.header) {
      const packet = data;
      const result = networkProtocol.processPacket(packet);
      
      if (result.needsAck) {
        const ackPacket = networkProtocol.createAckPacket(packet, 'server');
        socket.emit(ACTIONS.PACKET_ACK, ackPacket);
      }
      
      socketId = packet.payload.socketId;
      code = packet.payload.code;
    } else {
      socketId = data.socketId;
      code = data.code;
    }
    
    const targetSocket = io.sockets.sockets.get(socketId);
    if (targetSocket) {
      const roomId = userSocketMap[socket.id]?.roomId;
      sendTCPPacket(targetSocket, ACTIONS.CODE_CHANGE, { code }, socketId, roomId);
    }
  });

  // ----------------------------------------
  // Cursor Change (UDP - Fast)
  // ----------------------------------------
  socket.on(ACTIONS.CURSOR_CHANGE, (data) => {
    const packet = data;
    
    if (packet.header) {
      networkProtocol.processPacket(packet);
      const { roomId, cursor } = packet.payload;
      
      socket.in(roomId).emit(ACTIONS.CURSOR_CHANGE,
        networkProtocol.createUDPPacket(
          ACTIONS.CURSOR_CHANGE,
          { cursor, senderId: socket.id, username: userSocketMap[socket.id]?.username },
          'server',
          'broadcast',
          roomId
        )
      );
    }
  });

  // ----------------------------------------
  // Packet Acknowledgment
  // ----------------------------------------
  socket.on(ACTIONS.PACKET_ACK, (ackPacket) => {
    networkProtocol.handleAck(ackPacket);
  });

  // ----------------------------------------
  // Ping/Pong for latency measurement
  // ----------------------------------------
  socket.on(ACTIONS.PACKET_PING, (data) => {
    socket.emit(ACTIONS.PACKET_PONG, {
      ...data,
      serverTimestamp: Date.now(),
    });
  });

  // ----------------------------------------
  // Network Statistics Request
  // ----------------------------------------
  socket.on(ACTIONS.NETWORK_STATS, () => {
    socket.emit(ACTIONS.NETWORK_STATS, {
      stats: networkProtocol.getStats(),
      timestamp: Date.now(),
    });
  });

  // ----------------------------------------
  // Disconnection (TCP - Reliable)
  // ----------------------------------------
  socket.on("disconnecting", () => {
    const rooms = [...socket.rooms];
    const userInfo = userSocketMap[socket.id];
    
    rooms.forEach((roomId) => {
      // Broadcast disconnection to room (TCP - reliable)
      broadcastTCPPacket(roomId, ACTIONS.DISCONNECTED, {
        socketId: socket.id,
        username: userInfo?.username,
        disconnectedAt: Date.now(),
      }, socket.id);
    });

    // Cleanup
    delete userSocketMap[socket.id];
    lastSequenceNum.delete(socket.id);
    
    console.log(`[Disconnect] ${userInfo?.username || 'Unknown'} disconnected`);
  });
});

// ============================================
// REST API Endpoints
// ============================================

// Compile code endpoint
app.post("/compile", async (req, res) => {
  const { code, language } = req.body;

  try {
    console.log("Compilation Request:", { language });

    const response = await axios.post("https://api.jdoodle.com/v1/execute", {
      script: code,
      language: language,
      versionIndex: languageConfig[language]?.versionIndex || "0",
      clientId: process.env.JDOODLE_CLIENT_ID || "11fbfd63f56e91b28ae9d3196ddae4d8",
      clientSecret: process.env.JDOODLE_CLIENT_SECRET || "167b9f9ab186e8924e1631285e5c95a4080f94ce9167ef5ab8f92c342515f85c",
    });

    res.json(response.data);
  } catch (error) {
    console.error("Compilation Error:", error.response?.data || error.message);
    res.status(500).json({ error: "Failed to compile code" });
  }
});

// Get room info (for debugging/admin)
app.get("/room/:roomId", (req, res) => {
  const { roomId } = req.params;
  const room = roomInfo.get(roomId);
  const clients = getAllConnectedClients(roomId);
  
  if (!room) {
    return res.status(404).json({ error: "Room not found" });
  }
  
  res.json({
    roomId,
    createdAt: room.createdAt,
    clientCount: clients.length,
    clients: clients.map(c => ({ username: c.username, joinedAt: c.joinedAt })),
  });
});

// Get network statistics
app.get("/network-stats", (req, res) => {
  res.json(networkProtocol.getStats());
});

// Validate auth key
app.post("/validate-auth", (req, res) => {
  const { roomId, authKey } = req.body;
  const room = roomInfo.get(roomId);
  
  if (!room) {
    return res.json({ valid: false, message: "Room does not exist" });
  }
  
  if (room.authKey === authKey) {
    return res.json({ valid: true, message: "Authentication successful" });
  }
  
  return res.json({ valid: false, message: "Invalid authentication key" });
});

// ============================================
// Server Startup
// ============================================

const PORT = process.env.PORT || 5000;
server.listen(PORT, () => {
  console.log(`
╔══════════════════════════════════════════════════════════════╗
║     Real-Time Code Collaboration Server                       ║
║     Running on port ${PORT}                                       ║
╠══════════════════════════════════════════════════════════════╣
║  Protocol: TCP/UDP-like packet communication                  ║
║  Features:                                                    ║
║    • TCP: Reliable delivery with ACK/retransmission          ║
║    • UDP: Fast delivery for real-time code changes           ║
║    • Authentication key system                                ║
║    • Network statistics tracking                              ║
╚══════════════════════════════════════════════════════════════╝
  `);
});

// Graceful shutdown
process.on("SIGTERM", () => {
  console.log("Shutting down server...");
  networkProtocol.destroy();
  server.close(() => {
    console.log("Server closed");
    process.exit(0);
  });
});
