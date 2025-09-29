package models

import (
	"time"
)

type MemberStatus int

const (
	Alive   MemberStatus = iota // Node is healthy and participating.
	Suspect                     // Node is suspected of having failed but not yet confirmed.
	Failed                      // Node has been confirmed as failed.
	Left                        // Node has voluntarily left the group.
)

// String provides a human-readable representation for the MemberStatus enum.
func (s MemberStatus) String() string {
	return [...]string{"Alive", "Suspect", "Failed", "Left"}[s]
}

// Member represents a single node within the distributed group.
type Member struct {
	ID           string       // Unique identifier (IP:Port:Timestamp).
	Incarnation  int          // A counter to differentiate between node restarts.
	Status       MemberStatus // The current health status of the node.
	LastUpdated  time.Time    // Timestamp of the last known heartbeat or update.
	suspectTimer *time.Timer  // A timer used by the PingAck protocol for the suspicion period.
}

// MessageType defines the kind of message being sent.
type MessageType int

const (
	Ping MessageType = iota
	Ack
	Join
	Leave
	GossipMsg
	ProtocolSwitch // New message type for protocol synchronization
)

// Message is the wrapper for all communication between nodes.
type Message struct {
	Type    MessageType
	Payload []byte
}

// GossipPayload is the content of a gossip message.
type GossipPayload struct {
	SourceID       string
	MembershipList map[string]*Member
	Protocol       string // Used to sync protocol on join
	UseSuspicion   bool   // Used to sync suspicion mode on join
}

// New payload type for protocol switch messages
type ProtocolSwitchPayload struct {
	SourceID     string
	Protocol     string
	UseSuspicion bool
}

// GetSuspectTimer returns the suspect timer for the member.
func (m *Member) GetSuspectTimer() *time.Timer {
	return m.suspectTimer
}

// SetSuspectTimer sets the suspect timer for the member.
func (m *Member) SetSuspectTimer(t *time.Timer) {
	m.suspectTimer = t
}
