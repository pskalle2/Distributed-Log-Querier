package node

import (
	failuredetector "g78-mp2/failure_detector"
	"g78-mp2/models"
	"log"
	"net"
	"strings"
	"sync"
	// "g78-mp2/utils"
	// "fmt"
)

type Node struct {
	Mu              sync.RWMutex                    // A mutex to protect concurrent access to shared state like the membership list.
	MembershipList  map[string]*models.Member       // The local view of the group's membership. Maps member ID to Member struct.
	SelfID          string                          // The unique ID of this node.
	Introducer      string                          // The address of the well-known introducer node.
	Conn            *net.UDPConn                    // The UDP connection used for all communication.
	Detector        failuredetector.FailureDetector // The currently active failure detection protocol (Gossip or PingAck).
	Protocol        string                          // The name of the current protocol.
	Logger          *log.Logger                     // Logger for writing events to a file.
	StopDetector    chan struct{}                   // A channel to signal the failure detector goroutine to stop.
	MessageDropRate float64                         // The rate at which to artificially drop incoming messages for testing.
	UseSus    bool							// Whether to use the suspicion mechanism.
}

// logEvent writes a standardized message to the log file.
func (n *Node) logEvent(eventType, sourceID, details string) {
	n.Logger.Printf("[%s] Source: %s, Details: %s", eventType, sourceID, details)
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
	n.Conn.WriteToUDP(msg, addr)
}

// SetMessageDropRate safely sets the message drop rate.
func (n *Node) SetMessageDropRate(rate float64) {
	n.Mu.Lock()
	defer n.Mu.Unlock()
	n.MessageDropRate = rate
}

// GetMessageDropRate safely gets the message drop rate.
func (n *Node) GetMessageDropRate() float64 {
	n.Mu.RLock()
	defer n.Mu.RUnlock()
	return n.MessageDropRate
}

// GetSelfID returns the node's own unique ID.
func (n *Node) GetSelfID() string {
	return n.SelfID
}

// GetMembershipList returns the node's current view of the membership list.
func (n *Node) GetMembershipList() map[string]*models.Member {
	return n.MembershipList
}

// UseSuspicion returns whether the node is configured to use the suspicion mechanism.
func (n *Node) UseSuspicion() bool {
	// This can be a hardcoded value or a configurable field on the Node struct.
	// For now, let's assume it's based on the protocol.
	return n.UseSus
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
	n.Mu.Lock()
}

// Unlock releases a write lock on the node's mutex.
func (n *Node) Unlock() {
	n.Mu.Unlock()
}

// RLock acquires a read lock on the node's mutex.
func (n *Node) RLock() {
	n.Mu.RLock()
}

// RUnlock releases a read lock on the node's mutex.
func (n *Node) RUnlock() {
	n.Mu.RUnlock()
}
