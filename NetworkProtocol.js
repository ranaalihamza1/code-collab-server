/**
 * NetworkProtocol.js - Implements TCP/UDP-like packet protocol for real-time collaboration
 * 
 * This module simulates network protocols at the application layer:
 * - TCP-like: Reliable delivery with acknowledgments and retransmission
 * - UDP-like: Fast delivery without acknowledgments, uses sequence numbers
 * 
 * Packet Structure:
 * {
 *   header: {
 *     packetId: string,      // Unique packet identifier
 *     sequenceNum: number,   // Sequence number for ordering
 *     timestamp: number,     // When packet was created
 *     protocol: 'TCP' | 'UDP',
 *     type: string,          // Action type
 *     sourceId: string,      // Sender socket ID
 *     destId: string,        // Receiver socket ID (or 'broadcast')
 *     roomId: string,        // Room identifier
 *     checksum: string,      // Data integrity check
 *     flags: {
 *       SYN: boolean,        // Synchronize (connection establishment)
 *       ACK: boolean,        // Acknowledgment
 *       FIN: boolean,        // Finish (connection termination)
 *       RST: boolean,        // Reset
 *     }
 *   },
 *   payload: any,            // Actual data
 *   metadata: {
 *     retryCount: number,    // Number of retransmission attempts
 *     priority: number,      // Packet priority (0-10)
 *     ttl: number,           // Time to live in ms
 *   }
 * }
 */

const crypto = require('crypto');

class NetworkProtocol {
  constructor() {
    // Pending acknowledgments for TCP packets
    this.pendingAcks = new Map();
    
    // Sequence numbers per connection
    this.sequenceNumbers = new Map();
    
    // Received packets for duplicate detection
    this.receivedPackets = new Map();
    
    // Configuration
    this.config = {
      TCP_TIMEOUT: 3000,        // TCP acknowledgment timeout (ms)
      TCP_MAX_RETRIES: 3,       // Maximum retransmission attempts
      UDP_SEQUENCE_WINDOW: 100, // Window size for UDP packet ordering
      PACKET_TTL: 30000,        // Packet time-to-live (ms)
      CLEANUP_INTERVAL: 10000,  // Cleanup interval for old packets
    };
    
    // Statistics
    this.stats = {
      tcpPacketsSent: 0,
      tcpPacketsReceived: 0,
      tcpRetransmissions: 0,
      tcpAcksSent: 0,
      tcpAcksReceived: 0,
      udpPacketsSent: 0,
      udpPacketsReceived: 0,
      udpPacketsDropped: 0,
      totalBytesTransferred: 0,
      averageLatency: 0,
      latencySamples: [],
    };
    
    // Start cleanup interval
    this.cleanupInterval = setInterval(() => this.cleanup(), this.config.CLEANUP_INTERVAL);
  }

  /**
   * Generate a unique packet ID
   */
  generatePacketId() {
    return crypto.randomBytes(8).toString('hex');
  }

  /**
   * Calculate checksum for data integrity
   * Uses same algorithm as client for compatibility
   */
  calculateChecksum(data) {
    const str = JSON.stringify(data);
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
      const char = str.charCodeAt(i);
      hash = ((hash << 5) - hash) + char;
      hash = hash & hash;
    }
    return Math.abs(hash).toString(16).substring(0, 8);
  }

  /**
   * Get next sequence number for a connection
   */
  getNextSequenceNum(connectionId) {
    const current = this.sequenceNumbers.get(connectionId) || 0;
    this.sequenceNumbers.set(connectionId, current + 1);
    return current + 1;
  }

  /**
   * Create a TCP packet (reliable delivery)
   */
  createTCPPacket(type, payload, sourceId, destId, roomId, flags = {}) {
    const connectionId = `${sourceId}-${roomId}`;
    const packet = {
      header: {
        packetId: this.generatePacketId(),
        sequenceNum: this.getNextSequenceNum(connectionId),
        timestamp: Date.now(),
        protocol: 'TCP',
        type,
        sourceId,
        destId,
        roomId,
        checksum: this.calculateChecksum(payload),
        flags: {
          SYN: flags.SYN || false,
          ACK: flags.ACK || false,
          FIN: flags.FIN || false,
          RST: flags.RST || false,
        }
      },
      payload,
      metadata: {
        retryCount: 0,
        priority: this.getTypePriority(type),
        ttl: this.config.PACKET_TTL,
      }
    };
    
    this.stats.tcpPacketsSent++;
    this.stats.totalBytesTransferred += JSON.stringify(packet).length;
    
    return packet;
  }

  /**
   * Create a UDP packet (fast delivery)
   */
  createUDPPacket(type, payload, sourceId, destId, roomId) {
    const connectionId = `${sourceId}-${roomId}`;
    const packet = {
      header: {
        packetId: this.generatePacketId(),
        sequenceNum: this.getNextSequenceNum(connectionId),
        timestamp: Date.now(),
        protocol: 'UDP',
        type,
        sourceId,
        destId,
        roomId,
        checksum: this.calculateChecksum(payload),
        flags: {
          SYN: false,
          ACK: false,
          FIN: false,
          RST: false,
        }
      },
      payload,
      metadata: {
        retryCount: 0,
        priority: this.getTypePriority(type),
        ttl: this.config.PACKET_TTL,
      }
    };
    
    this.stats.udpPacketsSent++;
    this.stats.totalBytesTransferred += JSON.stringify(packet).length;
    
    return packet;
  }

  /**
   * Create an acknowledgment packet
   */
  createAckPacket(originalPacket, sourceId) {
    const ackPacket = {
      header: {
        packetId: this.generatePacketId(),
        sequenceNum: originalPacket.header.sequenceNum,
        timestamp: Date.now(),
        protocol: 'TCP',
        type: 'PACKET_ACK',
        sourceId,
        destId: originalPacket.header.sourceId,
        roomId: originalPacket.header.roomId,
        checksum: this.calculateChecksum({ ack: originalPacket.header.packetId }),
        flags: {
          SYN: false,
          ACK: true,
          FIN: false,
          RST: false,
        }
      },
      payload: {
        ackPacketId: originalPacket.header.packetId,
        receivedAt: Date.now(),
      },
      metadata: {
        retryCount: 0,
        priority: 10, // Highest priority for ACKs
        ttl: this.config.PACKET_TTL,
      }
    };
    
    this.stats.tcpAcksSent++;
    return ackPacket;
  }

  /**
   * Process received packet
   */
  processPacket(packet) {
    const { header } = packet;
    
    // Validate checksum
    if (!this.validateChecksum(packet)) {
      console.log(`[NetworkProtocol] Checksum mismatch for packet ${header.packetId}`);
      return { valid: false, reason: 'checksum_mismatch' };
    }
    
    // Check TTL
    if (Date.now() - header.timestamp > packet.metadata.ttl) {
      console.log(`[NetworkProtocol] Packet ${header.packetId} expired (TTL exceeded)`);
      return { valid: false, reason: 'ttl_exceeded' };
    }
    
    // Check for duplicates
    if (this.isDuplicate(packet)) {
      console.log(`[NetworkProtocol] Duplicate packet ${header.packetId} detected`);
      return { valid: false, reason: 'duplicate' };
    }
    
    // Mark as received
    this.markReceived(packet);
    
    // Update statistics
    if (header.protocol === 'TCP') {
      this.stats.tcpPacketsReceived++;
    } else {
      this.stats.udpPacketsReceived++;
    }
    
    // Calculate latency
    const latency = Date.now() - header.timestamp;
    this.updateLatencyStats(latency);
    
    return { 
      valid: true, 
      latency,
      needsAck: header.protocol === 'TCP' && !header.flags.ACK,
    };
  }

  /**
   * Handle acknowledgment received
   */
  handleAck(ackPacket) {
    const ackPacketId = ackPacket.payload.ackPacketId;
    const pending = this.pendingAcks.get(ackPacketId);
    
    if (pending) {
      // Calculate round-trip time
      const rtt = Date.now() - pending.sentAt;
      this.updateLatencyStats(rtt);
      
      // Clear pending
      clearTimeout(pending.timeout);
      this.pendingAcks.delete(ackPacketId);
      
      this.stats.tcpAcksReceived++;
      
      console.log(`[NetworkProtocol] ACK received for ${ackPacketId}, RTT: ${rtt}ms`);
      return { success: true, rtt };
    }
    
    return { success: false, reason: 'no_pending_packet' };
  }

  /**
   * Register packet for acknowledgment tracking
   */
  registerForAck(packet, retransmitCallback) {
    const timeoutId = setTimeout(() => {
      this.handleTimeout(packet, retransmitCallback);
    }, this.config.TCP_TIMEOUT);
    
    this.pendingAcks.set(packet.header.packetId, {
      packet,
      sentAt: Date.now(),
      timeout: timeoutId,
      retransmitCallback,
    });
  }

  /**
   * Handle TCP timeout (retransmission)
   */
  handleTimeout(packet, retransmitCallback) {
    const pending = this.pendingAcks.get(packet.header.packetId);
    
    if (!pending) return;
    
    if (packet.metadata.retryCount >= this.config.TCP_MAX_RETRIES) {
      console.log(`[NetworkProtocol] Max retries reached for packet ${packet.header.packetId}`);
      this.pendingAcks.delete(packet.header.packetId);
      return;
    }
    
    // Retransmit
    packet.metadata.retryCount++;
    this.stats.tcpRetransmissions++;
    
    console.log(`[NetworkProtocol] Retransmitting packet ${packet.header.packetId} (attempt ${packet.metadata.retryCount})`);
    
    if (retransmitCallback) {
      retransmitCallback(packet);
      this.registerForAck(packet, retransmitCallback);
    }
  }

  /**
   * Validate packet checksum
   */
  validateChecksum(packet) {
    const calculatedChecksum = this.calculateChecksum(packet.payload);
    return calculatedChecksum === packet.header.checksum;
  }

  /**
   * Check if packet is duplicate
   */
  isDuplicate(packet) {
    const key = `${packet.header.sourceId}-${packet.header.packetId}`;
    return this.receivedPackets.has(key);
  }

  /**
   * Mark packet as received
   */
  markReceived(packet) {
    const key = `${packet.header.sourceId}-${packet.header.packetId}`;
    this.receivedPackets.set(key, {
      receivedAt: Date.now(),
      sequenceNum: packet.header.sequenceNum,
    });
  }

  /**
   * Get priority for packet type
   */
  getTypePriority(type) {
    const priorities = {
      'tcp:join': 10,
      'tcp:joined': 10,
      'tcp:auth-request': 10,
      'tcp:auth-success': 10,
      'tcp:sync-code': 8,
      'tcp:disconnected': 9,
      'udp:code-change': 5,
      'udp:cursor-change': 3,
      'udp:selection-change': 3,
    };
    return priorities[type] || 5;
  }

  /**
   * Update latency statistics
   */
  updateLatencyStats(latency) {
    this.stats.latencySamples.push(latency);
    
    // Keep only last 100 samples
    if (this.stats.latencySamples.length > 100) {
      this.stats.latencySamples.shift();
    }
    
    // Calculate average
    const sum = this.stats.latencySamples.reduce((a, b) => a + b, 0);
    this.stats.averageLatency = Math.round(sum / this.stats.latencySamples.length);
  }

  /**
   * Get network statistics
   */
  getStats() {
    return {
      ...this.stats,
      pendingAcks: this.pendingAcks.size,
      activeConnections: this.sequenceNumbers.size,
    };
  }

  /**
   * Cleanup old data
   */
  cleanup() {
    const now = Date.now();
    
    // Clean old received packets
    for (const [key, data] of this.receivedPackets.entries()) {
      if (now - data.receivedAt > this.config.PACKET_TTL) {
        this.receivedPackets.delete(key);
      }
    }
  }

  /**
   * Reset statistics
   */
  resetStats() {
    this.stats = {
      tcpPacketsSent: 0,
      tcpPacketsReceived: 0,
      tcpRetransmissions: 0,
      tcpAcksSent: 0,
      tcpAcksReceived: 0,
      udpPacketsSent: 0,
      udpPacketsReceived: 0,
      udpPacketsDropped: 0,
      totalBytesTransferred: 0,
      averageLatency: 0,
      latencySamples: [],
    };
  }

  /**
   * Destroy protocol handler
   */
  destroy() {
    clearInterval(this.cleanupInterval);
    this.pendingAcks.clear();
    this.sequenceNumbers.clear();
    this.receivedPackets.clear();
  }
}

module.exports = NetworkProtocol;
