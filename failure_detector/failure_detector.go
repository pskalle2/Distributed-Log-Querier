package failuredetector

import (
	"fmt"
	"g78-mp2/models"
	"g78-mp2/utils"
	"math/rand"
	"sync"
	"time"
)

// The timing parameters for the failure detection protocols.
const (
    ProtocolPeriod = 600 * time.Millisecond 
    AckTimeout     = 400 * time.Millisecond
    FailureTimeout = 2 * time.Second        
    CleanupTimeout = 4 * time.Second        
)
// Interface that allows for switching between protocols at runtime.
type FailureDetector interface {
	Run(stop <-chan struct{})
	HandleMessage(msg models.Message)
}

// Defines the methods a node must implement for the detector to use it.
type NodeCommunicator interface {
	GetSelfID() string
	GetMembershipList() map[string]*models.Member
	UseSuspicion() bool
	GetIntroducer() string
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
	// Create and send gossip message.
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

		// Handles transitions from Alive --> Suspect and Suspect --> Failed.
		if d.node.UseSuspicion() {
			if member.Status == models.Alive && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Suspect, now
				d.node.LogEvent("SUSPECT", d.node.GetSelfID(), fmt.Sprintf("Node %s suspected", id))
				fmt.Printf("[SUSPICION] Node %s is suspected by %s\n", id, d.node.GetSelfID())
			} else if member.Status == models.Suspect && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Failed, now
				d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed", id))
			}
		} else {
			if member.Status == models.Alive && now.Sub(member.LastUpdated) > FailureTimeout {
				member.Status, member.LastUpdated = models.Failed, now
				d.node.LogEvent("FAIL", d.node.GetSelfID(), fmt.Sprintf("Node %s marked as failed (no suspicion)", id))
			}
		}

		if (member.Status == models.Failed || member.Status == models.Left) && now.Sub(member.LastUpdated) > CleanupTimeout {
			toCleanup = append(toCleanup, id)
		}
	}
	// Cleanup failed state.
	for _, id := range toCleanup {
		delete(d.node.GetMembershipList(), id)
		d.node.LogEvent("CLEANUP", d.node.GetSelfID(), fmt.Sprintf("Removed node %s", id))
	}
}

// selectRandomTargets chooses k random peers to gossip to. k = 3 in our design.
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
	case models.ProtocolSwitch:
		// Forward to node for handling
		if nodeHandler, ok := d.node.(interface{ HandleProtocolSwitch([]byte) }); ok {
			nodeHandler.HandleProtocolSwitch(msg.Payload)
		} else {
		}
	default:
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
	// Reply with the current membership list and protocol info.
	payload := models.GossipPayload{
		SourceID:       d.node.GetSelfID(),
		MembershipList: d.node.GetMembershipList(),
		Protocol:       d.node.(interface{ GetProtocol() string }).GetProtocol(),
		UseSuspicion:   d.node.UseSuspicion(),
	}
	encodedPayload, _ := utils.Encode(payload)
	gossipMsg := models.Message{Type: models.GossipMsg, Payload: encodedPayload}
	encodedMsg, _ := utils.Encode(gossipMsg)
	d.node.SendMessageToMember(newMemberID, encodedMsg)
}

// handleJoin is for the introducer to add a new node and send it the member list.
func (d *PingAckDetector) handleJoin(newMemberID string) {
	d.node.Lock()

	member, exists := d.node.GetMembershipList()[newMemberID]
	now := time.Now()
	created := false
	rejoined := false

	if !exists {
		member = &models.Member{
			ID:          newMemberID,
			Status:      models.Alive,
			LastUpdated: now,
			Incarnation: 1,
		}
		d.node.GetMembershipList()[newMemberID] = member
		created = true
	} else {
		wasAlive := member.Status == models.Alive
		member.Status = models.Alive
		member.LastUpdated = now
		if !wasAlive {
			member.Incarnation++ // Rejoining node increments incarnation to invalidate old state.
			rejoined = true
		}
	}

	shouldNotifyNewMember := created || rejoined
	membershipSnapshot := d.node.GetMembershipList()
	protocolName := ""
	if getter, ok := d.node.(interface{ GetProtocol() string }); ok {
		protocolName = getter.GetProtocol()
	}
	useSuspicion := d.node.UseSuspicion()

	d.node.Unlock()

	// Non-introducer nodes replay join so the new members can reach every node in the group.
	switch {
	case created:
		d.node.LogEvent("JOIN", d.node.GetSelfID(), fmt.Sprintf("New member %s joined", newMemberID))
	case rejoined:
		d.node.LogEvent("REJOIN", d.node.GetSelfID(), fmt.Sprintf("Member %s rejoined", newMemberID))
	default:
		return
	}

	if shouldNotifyNewMember {
		payload := models.GossipPayload{
			SourceID:       d.node.GetSelfID(),
			MembershipList: membershipSnapshot,
			Protocol:       protocolName,
			UseSuspicion:   useSuspicion,
		}
		encodedPayload, err := utils.Encode(payload)
		if err == nil {
			gossipMsg := models.Message{Type: models.GossipMsg, Payload: encodedPayload}
			encodedMsg, encodeErr := utils.Encode(gossipMsg)
			if encodeErr == nil {
				d.node.SendMessageToMember(newMemberID, encodedMsg)
			} else {
				d.node.LogEvent("ERROR", d.node.GetSelfID(), fmt.Sprintf("Failed to encode membership payload for %s: %v", newMemberID, encodeErr))
			}
		} else {
			d.node.LogEvent("ERROR", d.node.GetSelfID(), fmt.Sprintf("Failed to encode gossip payload for %s: %v", newMemberID, err))
		}
	}

	if d.node.GetIntroducer() == "" && (created || rejoined) {
		joinMsg := models.Message{Type: models.Join, Payload: []byte(newMemberID)}
		encoded, err := utils.Encode(joinMsg)
		if err != nil {
			d.node.LogEvent("ERROR", d.node.GetSelfID(), fmt.Sprintf("Failed to re-encode join for %s: %v", newMemberID, err))
			return
		}

		for id, m := range d.node.GetMembershipList() {
			if id == newMemberID || id == d.node.GetSelfID() || m.Status != models.Alive {
				continue
			}
			d.node.SendMessageToMember(id, encoded)
		}
	}
}

// handleGossip merges an incoming membership list with the local one.
func (d *GossipDetector) handleGossip(payloadBytes []byte) {
	payload, err := utils.DecodeGossipPayload(payloadBytes)
	if err != nil {
		return
	}
	d.node.Lock()
	defer d.node.Unlock()

	// If this is a response to a join, switch protocol first.
	if payload.Protocol != "" {
		if node, ok := d.node.(interface {
			SwitchProtocol(protocol string, useSuspicion bool)
		}); ok {
			node.SwitchProtocol(payload.Protocol, payload.UseSuspicion)
		}
	}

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
type PingAckDetector struct {
	*GossipDetector
	pingList     []string             // List of members to ping.
	pingIndex    int                  // Index of next member to ping.
	pendingPings map[string]chan bool // Track pending ACKs.
	pingMutex    sync.RWMutex         // Protect pendingPings map.
}

// NewPingAckDetector creates a new PingAckDetector.
func NewPingAckDetector(n NodeCommunicator) *PingAckDetector {
	return &PingAckDetector{
		GossipDetector: NewGossipDetector(n),
		pendingPings:   make(map[string]chan bool),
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

// HandleMessage routes incoming Ping-Ack related messages.
func (d *PingAckDetector) HandleMessage(msg models.Message) {
	switch msg.Type {
	case models.Ping:
		ackMsg := models.Message{Type: models.Ack, Payload: []byte(d.node.GetSelfID())}
		encodedMsg, _ := utils.Encode(ackMsg)
		d.node.SendMessageToMember(string(msg.Payload), encodedMsg)
	case models.Ack:
		d.handleAck(string(msg.Payload))
	case models.Join:
		d.handleJoin(string(msg.Payload))
	case models.GossipMsg:
		d.handleGossip(msg.Payload)
	case models.Leave:
		d.handleLeave(string(msg.Payload))
	case models.ProtocolSwitch:
		// Forward to node for handling.
		if nodeHandler, ok := d.node.(interface{ HandleProtocolSwitch([]byte) }); ok {
			nodeHandler.HandleProtocolSwitch(msg.Payload)
		} else {
		}
	default:
	}
}

// handleAck processes an ACK, refuting suspicion.
func (d *PingAckDetector) handleAck(senderID string) {

	// Signal any pending timeout goroutine.
	d.pingMutex.Lock()
	if ackChan, exists := d.pendingPings[senderID]; exists {
		select {
		case ackChan <- true:
		default:
		}
		delete(d.pendingPings, senderID)
	} else {
	}
	d.pingMutex.Unlock()

	d.node.Lock()
	defer d.node.Unlock()

	memberList := d.node.GetMembershipList()
	if member, exists := memberList[senderID]; exists {

		// Cancel any existing suspect timer.
		if member.GetSuspectTimer() != nil {
			member.GetSuspectTimer().Stop()
			member.SetSuspectTimer(nil)
		}

		// Update member status and timestamp.
		member.Status = models.Alive
		member.LastUpdated = time.Now()
	} else {
	}
}

// pingNext pings the next member in a round-robin list.
func (d *PingAckDetector) pingNext() {

	d.node.Lock()

	// Rebuild ping list if needed
	if d.pingIndex >= len(d.pingList) {
		d.pingList = nil
		for id, member := range d.node.GetMembershipList() {
			// Include alive and suspected members, but not self, failed, or left members.
			if id != d.node.GetSelfID() && (member.Status == models.Alive || member.Status == models.Suspect) {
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

	// Check if member exists and is still valid to ping.
	memberList := d.node.GetMembershipList()
	if member, exists := memberList[targetID]; !exists || (member.Status != models.Alive && member.Status != models.Suspect) {
		d.node.Unlock()
		return
	}

	d.node.Unlock()

	// Set up ACK waiting mechanism.
	ackReceived := make(chan bool, 1)
	d.pingMutex.Lock()
	d.pendingPings[targetID] = ackReceived
	d.pingMutex.Unlock()

	// Send ping.
	pingMsg := models.Message{Type: models.Ping, Payload: []byte(d.node.GetSelfID())}
	encodedMsg, err := utils.Encode(pingMsg)
	if err != nil {
		// Clean up pending ping.
		d.pingMutex.Lock()
		delete(d.pendingPings, targetID)
		d.pingMutex.Unlock()
		return
	}

	d.node.SendMessageToMember(targetID, encodedMsg)

	// Set up timeout goroutine.
	go func() {
		timer := time.NewTimer(AckTimeout)
		defer timer.Stop()

		select {
		case <-timer.C:
			d.pingMutex.Lock()
			delete(d.pendingPings, targetID)
			d.pingMutex.Unlock()
			d.handleAckTimeout(targetID)
		case <-ackReceived:
			// ACK was received, no timeout action needed.
		}
	}()
}

// handleAckTimeout handles the case when no ACK is received within the timeout.
func (d *PingAckDetector) handleAckTimeout(targetID string) {
	d.node.Lock()
	defer d.node.Unlock()

	memberList := d.node.GetMembershipList()
	member, exists := memberList[targetID]
	if !exists {
		return
	}

	if d.node.UseSuspicion() {
		if member.Status == models.Alive {
			// Move to suspected
			member.Status = models.Suspect
			member.LastUpdated = time.Now()

			// Set up timer to move to failed after FailureTimeout.
			suspectTimer := time.AfterFunc(FailureTimeout, func() {
				d.handleSuspectTimeout(targetID)
			})
			member.SetSuspectTimer(suspectTimer)

			d.node.LogEvent("SUSPECT", targetID, "No ACK received, member suspected")
		} else if member.Status == models.Suspect {
			// Already suspected, mark as failed.
			member.Status = models.Failed
			member.LastUpdated = time.Now()
			if member.GetSuspectTimer() != nil {
				member.GetSuspectTimer().Stop()
				member.SetSuspectTimer(nil)
			}

			d.node.LogEvent("FAILED", targetID, "Member failed after suspicion period")
		}
	} else {
		// No suspicion, mark directly as failed.
		member.Status = models.Failed
		member.LastUpdated = time.Now()

		d.node.LogEvent("FAILED", targetID, "Member failed - no ACK received")
	}
}

// handleSuspectTimeout handles when a suspected member times out.
func (d *PingAckDetector) handleSuspectTimeout(targetID string) {
	d.node.Lock()
	defer d.node.Unlock()

	memberList := d.node.GetMembershipList()
	member, exists := memberList[targetID]
	if !exists || member.Status != models.Suspect {
		return
	}

	member.Status = models.Failed
	member.LastUpdated = time.Now()
	member.SetSuspectTimer(nil)

	d.node.LogEvent("FAILED", targetID, "Suspected member confirmed failed")
}

// checkCleanup removes old failed/left members from the list.
func (d *PingAckDetector) checkCleanup() {
	d.node.Lock()
	defer d.node.Unlock()

	var toCleanup []string
	now := time.Now()

	for id, member := range d.node.GetMembershipList() {
		if (member.Status == models.Failed || member.Status == models.Left) &&
			now.Sub(member.LastUpdated) > CleanupTimeout {
			toCleanup = append(toCleanup, id)
		}
	}

	for _, id := range toCleanup {
		delete(d.node.GetMembershipList(), id)
		d.node.LogEvent("CLEANUP", id, "Member removed from membership list")
	}

	if len(toCleanup) > 0 {
	}
}
