// All the events - Implementing TCP/UDP-like packet protocol
// TCP is used for reliable delivery (JOIN, SYNC, AUTH)
// UDP is used for fast delivery (CODE_CHANGE, CURSOR)

const ACTIONS = {
  // TCP-like reliable operations (require acknowledgment)
  JOIN: "tcp:join",
  JOINED: "tcp:joined",
  DISCONNECTED: "tcp:disconnected",
  SYNC_CODE: "tcp:sync-code",
  LEAVE: "tcp:leave",
  
  // Authentication actions (TCP - reliable)
  AUTH_REQUEST: "tcp:auth-request",
  AUTH_SUCCESS: "tcp:auth-success",
  AUTH_FAILURE: "tcp:auth-failure",
  
  // UDP-like fast operations (no acknowledgment, sequence-based)
  CODE_CHANGE: "udp:code-change",
  CURSOR_CHANGE: "udp:cursor-change",
  SELECTION_CHANGE: "udp:selection-change",
  
  // Packet protocol actions
  PACKET_ACK: "packet:ack",
  PACKET_RETRANSMIT: "packet:retransmit",
  PACKET_PING: "packet:ping",
  PACKET_PONG: "packet:pong",
  
  // Network statistics
  NETWORK_STATS: "network:stats",
};

module.exports = ACTIONS;
