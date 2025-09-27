package failuredetector

import (
	"fmt"
	"g78-mp2/models"
	"g78-mp2/utils"
	"math/rand"
	"time"
)

// These constants define the timing parameters for the failure detection protocols.
const (
	ProtocolPeriod = 750 * time.Millisecond // Time between gossip/ping rounds.
	AckTimeout     = 400 * time.Millisecond // Time to wait for an ACK in the PingAck protocol.
	FailureTimeout = 3 * time.Second        // Time before a node is marked as failed/suspected.
	CleanupTimeout = 6 * time.Second        // Time before a failed/left node is removed from the list.
)

// FailureDetector is an interface that allows for switching between protocols at runtime.
type FailureDetector interface {
	Run(stop <-chan struct{})
	HandleMessage(msg models.Message)
}

// NodeCommunicator defines the methods a node must implement for the detector to use it.
type NodeCommunicator interface {
	GetSelfID() string
	GetMembershipList() map[string]*models.Member
	UseSuspicion() bool
	LogEvent(eventType, source, description string)
	SendMessageToMember(targetID string, msg []byte)
	Lock()
	Unlock()
	RLock()
	RUnlock()
}

// GossipDetector implements failure detection using gossip-style heartbeating.
type GossipDetector struct {
	node NodeCommunicator
}

// NewGossipDetector creates a new GossipDetector.
func NewGossipDetector(n NodeCommunicator) *GossipDetector {
	return &GossipDetector{node: n}
}

// Run starts the main loop for the Gossip protocol.
func (d *GossipDetector) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(ProtocolPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			d.gossip()
			d.checkTimeouts()
		case <-stop:
			return
		}
	}
}

// gossip sends the membership list to a random subset of peers.
func (d *GossipDetector) gossip() {
	d.node.Lock()
	defer d.node.Unlock()

	// Update self's heartbeat.
	if self, ok := d.node.GetMembershipList()[d.node.GetSelfID()]; ok {
		self.LastUpdated = time.Now()
	}
	targets := d.selectRandomTargets(3)
	if len(targets) == 0 {
		return
	}
	payload := models.GossipPayload{SourceID: d.node.GetSelfID(), MembershipList: d.node.GetMembershipList()}
	encodedPayload, _ := utils.Encode(payload)
	gossipMsg := models.Message{Type: models.GossipMsg, Payload: encodedPayload}
	encodedMsg, _ := utils.Encode(gossipMsg)

	for _, targetID := range targets {
		d.node.SendMessageToMember(targetID, encodedMsg)
	}
}

// checkTimeouts implements the failure detection logic for gossip.
func (d *GossipDetector) checkTimeouts() {
	d.node.Lock()
	defer d.node.Unlock()
	var toCleanup []string
	now := time.Now()
	for id, member := range d.node.GetMembershipList() {
		if id == d.node.GetSelfID() {
			continue
		}

		if d.node.UseSuspicion() {
			// Logic WITH suspicion
			if member.Status == models.Alive && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Suspect, now
				d.node.LogEvent("SUSPECT", d.node.GetSelfID(), fmt.Sprintf("Node %s suspected", id))
				fmt.Printf("[SUSPICION] Node %s is suspected by %s\n", id, d.node.GetSelfID()) // Mandatory stdout
			} else if member.Status == models.Suspect && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Failed, now
				d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed", id))
			}
		} else {
			// Logic WITHOUT suspicion
			if member.Status == models.Alive && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Failed, now
				d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed (no suspicion)", id))
			}
		}

		if (member.Status == models.Failed || member.Status == models.Left) && now.Sub(member.LastUpdated) > CleanupTimeout {
			toCleanup = append(toCleanup, id)
		}
	}
	for _, id := range toCleanup {
		delete(d.node.GetMembershipList(), id)
		d.node.LogEvent("CLEANUP", d.node.GetSelfID(), fmt.Sprintf("Removed node %s", id))
	}
}

// selectRandomTargets chooses k random peers to gossip to.
func (d *GossipDetector) selectRandomTargets(k int) []string {
	var candidates []string
	for id, member := range d.node.GetMembershipList() {
		if id != d.node.GetSelfID() && member.Status == models.Alive {
			candidates = append(candidates, id)
		}
	}
	rand.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
	if len(candidates) < k {
		return candidates
	}
	return candidates[:k]
}

// HandleMessage routes incoming gossip-related messages.
func (d *GossipDetector) HandleMessage(msg models.Message) {
	switch msg.Type {
	case models.Join:
		d.handleJoin(string(msg.Payload))
	case models.GossipMsg:
		d.handleGossip(msg.Payload)
	case models.Leave:
		d.handleLeave(string(msg.Payload))
	}
}

// handleJoin is for the introducer to add a new node and send it the member list.
func (d *GossipDetector) handleJoin(newMemberID string) {
	d.node.Lock()
	defer d.node.Unlock()
	if _, ok := d.node.GetMembershipList()[newMemberID]; !ok {
		d.node.GetMembershipList()[newMemberID] = &models.Member{ID: newMemberID, Status: models.Alive, LastUpdated: time.Now()}
		d.node.LogEvent("JOIN", d.node.GetSelfID(), fmt.Sprintf("New member %s joined", newMemberID))
	}
	// Reply with the current membership list
	payload := models.GossipPayload{SourceID: d.node.GetSelfID(), MembershipList: d.node.GetMembershipList()}
	encodedPayload, _ := utils.Encode(payload)
	gossipMsg := models.Message{Type: models.GossipMsg, Payload: encodedPayload}
	encodedMsg, _ := utils.Encode(gossipMsg)
	d.node.SendMessageToMember(newMemberID, encodedMsg)
}

// handleGossip merges an incoming membership list with the local one.
func (d *GossipDetector) handleGossip(payloadBytes []byte) {
	payload, err := utils.DecodeGossipPayload(payloadBytes)
	if err != nil {
		return
	}
	d.node.Lock()
	defer d.node.Unlock()

	for id, incoming := range payload.MembershipList {
		local, exists := d.node.GetMembershipList()[id]
		if !exists {
			if incoming.Status < models.Failed {
				d.node.GetMembershipList()[id] = incoming
				d.node.LogEvent("DISCOVER", payload.SourceID, fmt.Sprintf("Discovered new member %s", id))
			}
		} else {
			if incoming.Incarnation > local.Incarnation {
				local.Incarnation, local.Status, local.LastUpdated = incoming.Incarnation, incoming.Status, time.Now()
			} else if incoming.Incarnation == local.Incarnation {
				if incoming.Status > local.Status {
					local.Status, local.LastUpdated = incoming.Status, time.Now()
				} else if incoming.Status == models.Alive && incoming.LastUpdated.After(local.LastUpdated) {
					local.LastUpdated = incoming.LastUpdated
				}
			}
		}
	}
}

// handleLeave marks a node as having left voluntarily.
func (d *GossipDetector) handleLeave(memberID string) {
	d.node.Lock()
	defer d.node.Unlock()
	if member, ok := d.node.GetMembershipList()[memberID]; ok && member.Status < models.Left {
		member.Status, member.LastUpdated = models.Left, time.Now()
		d.node.LogEvent("LEAVE_RCV", d.node.GetSelfID(), fmt.Sprintf("Received leave from %s", memberID))
	}
}

// PingAckDetector implements failure detection using direct Ping-Ack probing.
// It embeds GossipDetector to reuse its logic for Join, Leave, and initial state exchange.
type PingAckDetector struct {
	*GossipDetector
	pingList  []string
	pingIndex int
}

// NewPingAckDetector creates a new PingAckDetector.
func NewPingAckDetector(n NodeCommunicator) *PingAckDetector {
	return &PingAckDetector{
		GossipDetector: NewGossipDetector(n),
	}
}

// Run starts the main loop for the Ping-Ack protocol.
func (d *PingAckDetector) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(ProtocolPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			d.pingNext()
			d.checkCleanup()
		case <-stop:
			return
		}
	}
}

// pingNext pings the next member in a round-robin list.
func (d *PingAckDetector) pingNext() {
	d.node.Lock()
	if d.pingIndex >= len(d.pingList) {
		d.pingList = nil
		for id, member := range d.node.GetMembershipList() {
			if id != d.node.GetSelfID() && member.Status <= models.Suspect {
				d.pingList = append(d.pingList, id)
			}
		}
		rand.Shuffle(len(d.pingList), func(i, j int) { d.pingList[i], d.pingList[j] = d.pingList[j], d.pingList[i] })
		d.pingIndex = 0
	}
	if len(d.pingList) == 0 {
		d.node.Unlock()
		return
	}
	targetID := d.pingList[d.pingIndex]
	d.pingIndex++
	d.node.Unlock()

	pingMsg := models.Message{Type: models.Ping, Payload: []byte(d.node.GetSelfID())}
	encodedMsg, _ := utils.Encode(pingMsg)
	d.node.SendMessageToMember(targetID, encodedMsg)

	time.AfterFunc(AckTimeout, func() {
		d.node.Lock()
		defer d.node.Unlock()
		target, ok := d.node.GetMembershipList()[targetID]
		if !ok || target.Status != models.Alive {
			return
		}

		if d.node.UseSuspicion() {
			target.Status, target.LastUpdated = models.Suspect, time.Now()
			d.node.LogEvent("SUSPECT", d.node.GetSelfID(), fmt.Sprintf("Node %s suspected (no ACK)", targetID))
			fmt.Printf("[SUSPICION] Node %s is suspected by %s\n", targetID, d.node.GetSelfID()) // Mandatory stdout
			target.SetSuspectTimer(time.AfterFunc(FailureTimeout, func() {
				d.node.Lock()
				defer d.node.Unlock()
				if finalTarget, ok := d.node.GetMembershipList()[targetID]; ok && finalTarget.Status == models.Suspect {
					finalTarget.Status, finalTarget.LastUpdated = models.Failed, time.Now()
					d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed", targetID))
				}
			}))
		} else {
			target.Status, target.LastUpdated = models.Failed, time.Now()
			d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed (no ACK, no suspicion)", targetID))
		}
	})
}

// checkCleanup removes old failed/left members from the list.
func (d *PingAckDetector) checkCleanup() {
	d.node.Lock()
	defer d.node.Unlock()
	var toCleanup []string
	for id, member := range d.node.GetMembershipList() {
		if (member.Status == models.Failed || member.Status == models.Left) && time.Since(member.LastUpdated) > CleanupTimeout {
			toCleanup = append(toCleanup, id)
		}
	}
	for _, id := range toCleanup {
		delete(d.node.GetMembershipList(), id)
		d.node.LogEvent("CLEANUP", d.node.GetSelfID(), fmt.Sprintf("Removed node %s", id))
	}
}

// HandleMessage routes incoming Ping-Ack related messages.
func (d *PingAckDetector) HandleMessage(msg models.Message) {
	switch msg.Type {
	case models.Ping:
		ackMsg := models.Message{Type: models.Ack, Payload: []byte(d.node.GetSelfID())}
		encodedMsg, _ := utils.Encode(ackMsg)
		d.node.SendMessageToMember(string(msg.Payload), encodedMsg)
	case models.Ack:
		d.handleAck(string(msg.Payload))
	case models.Join: // Ping-ack relies on gossip for join
		d.handleJoin(string(msg.Payload))
	case models.GossipMsg: // Ping-ack relies on gossip for join
		d.handleGossip(msg.Payload)
	case models.Leave:
		d.handleLeave(string(msg.Payload))
	}
}

// handleAck processes an ACK, refuting suspicion.
func (d *PingAckDetector) handleAck(senderID string) {
	d.node.Lock()
	defer d.node.Unlock()
	if member, ok := d.node.GetMembershipList()[senderID]; ok {
		if member.Status == models.Suspect {
			if member.GetSuspectTimer() != nil {
				member.GetSuspectTimer().Stop()
			}
			member.Status = models.Alive
			d.node.LogEvent("REFUTE", senderID, "Suspicion refuted by ACK")
		}
		member.LastUpdated = time.Now()
	}
}
