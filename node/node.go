package node

import (
	"fmt"
	failuredetector "g78-mp2/failure_detector"
	"g78-mp2/models"
	"g78-mp2/utils"
	"log"
	"net"
	"strings"
	"sync"
	"time"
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
	UseSus          bool                            // Whether to use the suspicion mechanism.
	HasJoined       bool                            // Tracks if the node has successfully joined before.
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

// GetIntroducer returns the introducer's address.
func (n *Node) GetIntroducer() string {
	return n.Introducer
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

// GetProtocol returns the node's current protocol name.
func (n *Node) GetProtocol() string {
	return n.Protocol
}

// SwitchProtocol changes the node's failure detection protocol and mode.
func (n *Node) SwitchProtocol(protocol string, useSuspicion bool) {
	// Stop current detector
	if n.StopDetector != nil {
		close(n.StopDetector)
	}

	n.Protocol = protocol
	n.UseSus = useSuspicion
	n.StopDetector = make(chan struct{})

	now := time.Now()
	for _, member := range n.MembershipList {
		if member.Status == models.Alive || member.Status == models.Suspect {
			member.LastUpdated = now
		}
	}

	// Start new detector based on the switched protocol
	if n.Protocol == "PingAck" {
		n.Detector = failuredetector.NewPingAckDetector(n)
	} else {
		n.Detector = failuredetector.NewGossipDetector(n)
	}

	go n.Detector.Run(n.StopDetector)

	suspectModeStr := "nosuspect"
	if useSuspicion {
		suspectModeStr = "suspect"
	}
	n.logEvent("PROTOCOL_SWITCH_SYNC", n.SelfID,
		"Switched to "+protocol+" with "+suspectModeStr+" mode after joining")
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

// BroadcastProtocolSwitch sends protocol switch message to all alive members.
func (n *Node) BroadcastProtocolSwitch(protocol string, useSuspicion bool) {
	n.Mu.RLock()
	defer n.Mu.RUnlock()

	payload := models.ProtocolSwitchPayload{
		SourceID:     n.SelfID,
		Protocol:     protocol,
		UseSuspicion: useSuspicion,
	}

	encodedPayload, err := utils.Encode(payload)
	if err != nil {
		n.logEvent("ERROR", n.SelfID, "Failed to encode protocol switch payload")
		return
	}

	switchMsg := models.Message{
		Type:    models.ProtocolSwitch,
		Payload: encodedPayload,
	}

	encodedMsg, err := utils.Encode(switchMsg)
	if err != nil {
		n.logEvent("ERROR", n.SelfID, "Failed to encode protocol switch message")
		return
	}

	memberCount := 0
	for memberID, member := range n.MembershipList {
		if memberID != n.SelfID && member.Status == models.Alive {
			memberCount++
			n.sendMessageToMember(memberID, encodedMsg)
		}
	}

	n.logEvent("PROTOCOL_SWITCH_SENT", n.SelfID, fmt.Sprintf("Protocol switch broadcast sent to %d members", memberCount))
}

// HandleProtocolSwitch processes incoming protocol switch messages.
func (n *Node) HandleProtocolSwitch(payloadBytes []byte) {

	payload, err := utils.DecodeProtocolSwitchPayload(payloadBytes)
	if err != nil {
		n.logEvent("ERROR", n.SelfID, "Failed to decode protocol switch payload")
		return
	}
	// Don't process our own protocol switch message.s
	if payload.SourceID == n.SelfID {
		return
	}

	n.Mu.Lock()
	defer n.Mu.Unlock()

	// Stop current detector.
	if n.StopDetector != nil {
		close(n.StopDetector)
	}

	n.Protocol = payload.Protocol
	n.UseSus = payload.UseSuspicion
	n.StopDetector = make(chan struct{})

	now := time.Now()
	for _, member := range n.MembershipList {
		if member.Status == models.Alive || member.Status == models.Suspect {
			member.LastUpdated = now
		}
	}

	// Start new detector based on the switched protocol.
	if n.Protocol == "PingAck" {
		n.Detector = failuredetector.NewPingAckDetector(n)
	} else {
		n.Detector = failuredetector.NewGossipDetector(n)
	}

	// Start the new detector.
	go n.Detector.Run(n.StopDetector)

	suspectModeStr := "nosuspect"
	if n.UseSus {
		suspectModeStr = "suspect"
	}
	n.logEvent("PROTOCOL_SWITCH_RCV", payload.SourceID,
		"Switched to "+n.Protocol+" with "+suspectModeStr+" mode")
}
