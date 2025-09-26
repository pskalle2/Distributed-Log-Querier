package node

import (
	failuredetector "g78-mp2/failure_detector"
	"g78-mp2/models"
	"log"
	"net"
	"strings"
	"sync"
)

type Node struct {
	mu              sync.RWMutex                    // A mutex to protect concurrent access to shared state like the membership list.
	membershipList  map[string]*models.Member       // The local view of the group's membership. Maps member ID to Member struct.
	selfID          string                          // The unique ID of this node.
	introducer      string                          // The address of the well-known introducer node.
	conn            *net.UDPConn                    // The UDP connection used for all communication.
	detector        failuredetector.FailureDetector // The currently active failure detection protocol (Gossip or PingAck).
	protocol        string                          // The name of the current protocol.
	logger          *log.Logger                     // Logger for writing events to a file.
	stopDetector    chan struct{}                   // A channel to signal the failure detector goroutine to stop.
	messageDropRate float64                         // The rate at which to artificially drop incoming messages for testing.
}

// logEvent writes a standardized message to the log file.
func (n *Node) logEvent(eventType, sourceID, details string) {
	n.logger.Printf("[%s] Source: %s, Details: %s", eventType, sourceID, details)
}

// sendMessageToMember sends a byte slice to a specific member.
func (n *Node) sendMessageToMember(memberID string, msg []byte) {
	parts := strings.Split(memberID, ":")
	if len(parts) < 2 {
		return
	}
	addr, err := net.ResolveUDPAddr("udp", parts[0]+":"+parts[1])
	if err != nil {
		return
	}
	n.conn.WriteToUDP(msg, addr)
}

// SetMessageDropRate safely sets the message drop rate.
func (n *Node) SetMessageDropRate(rate float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.messageDropRate = rate
}

// GetMessageDropRate safely gets the message drop rate.
func (n *Node) GetMessageDropRate() float64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.messageDropRate
}

// GetSelfID returns the node's own unique ID.
func (n *Node) GetSelfID() string {
	return n.selfID
}

// GetMembershipList returns the node's current view of the membership list.
func (n *Node) GetMembershipList() map[string]*models.Member {
	return n.membershipList
}

// UseSuspicion returns whether the node is configured to use the suspicion mechanism.
func (n *Node) UseSuspicion() bool {
	// This can be a hardcoded value or a configurable field on the Node struct.
	// For now, let's assume it's based on the protocol.
	return n.protocol == "gossip+suspicion" || n.protocol == "ping+suspicion"
}

// LogEvent logs a formatted event.
func (n *Node) LogEvent(eventType, source, description string) {
	n.logEvent(eventType, source, description)
}

// SendMessageToMember sends a message to a specific member.
func (n *Node) SendMessageToMember(targetID string, msg []byte) {
	n.sendMessageToMember(targetID, msg)
}

// Lock acquires a write lock on the node's mutex.
func (n *Node) Lock() {
	n.mu.Lock()
}

// Unlock releases a write lock on the node's mutex.
func (n *Node) Unlock() {
	n.mu.Unlock()
}

// RLock acquires a read lock on the node's mutex.
func (n *Node) RLock() {
	n.mu.RLock()
}

// RUnlock releases a read lock on the node's mutex.
func (n *Node) RUnlock() {
	n.mu.RUnlock()
}
