package main

import (
	"bufio"
	"flag"
	"fmt"
	"g78-mp2/models"
	"g78-mp2/node"
	"g78-mp2/utils"
	"log"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
	failuredetector "g78-mp2/failure_detector"
)

/* main: Entry point for the daemon, this is responsible for initializing the node and setting
up the writing to the log file.
*/

func main() {
	//Setting up ports and command line arguments for the user.
	port_ := flag.Int("port", 5000, "Listening port number")
	introducerAddr_ := flag.String("introducer", "", "Introducer address (optional, defaults based on IP)")
	flag.Parse()

	// Set up logging to a file in our directory.
	flags_ := os.O_APPEND | os.O_CREATE | os.O_WRONLY
	permissions_ := os.FileMode(0666)
	logFile, err := os.OpenFile("./server/mp2.log", flags_, permissions_)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}
	defer logFile.Close()
	logger := log.New(logFile, "", log.LstdFlags) //Reroute logger to the log file rather than console.

	introducerAddr := *introducerAddr_
	const introducerIP = "172.22.95.188"
	const introducerPort = 5000
	localIP := utils.GetOutboundIP()

	if introducerAddr == "" {
		if localIP == introducerIP {
			fmt.Println("Starting as the introducer node.")
			introducerAddr = ""
		} else {
			introducerAddr = fmt.Sprintf("%s:%d", introducerIP, introducerPort)
			fmt.Printf("Configured to join introducer at %s\n", introducerAddr)
		}
	}

	// Create and start the node.
	node, err := CreateNewNode(logger, introducerAddr, *port_)
	if err != nil {
		logger.Fatalf("Failed to create node: %v", err)
	}
	go Begin(node)
	inputHandler(node)
}

// CreateNewNode:Initializes a new Node with the given logger, introducer address, and port.
func CreateNewNode(logger *log.Logger, introducer string, port int) (*node.Node, error) {
	serverAddresses, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve UDP address: %v", err)
	}
	conn_, err := net.ListenUDP("udp", serverAddresses)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on UDP port: %v", err)
	}
	localTime := time.Now()
	utcTime := localTime.UTC()
	timestamp := utcTime.Format("2006-01-02 15:04:05")
	selfID := fmt.Sprintf("%s:%d:%s", utils.GetOutboundIP(), port, timestamp)
	node := &node.Node{
		MembershipList: make(map[string]*models.Member),
		SelfID:         selfID,
		Introducer:     introducer,
		Conn:           conn_,
		Logger:         logger,
		Protocol:       "PingAck",
		StopDetector:   make(chan struct{}),
		HasJoined:      false,
	}
	node.MembershipList[selfID] = &models.Member{ID: selfID, Status: models.Alive, LastUpdated: time.Now()}
	return node, nil
}

// inputHandler: handles user input commands in a loop.
func inputHandler(node *node.Node) {
	fmt.Println("Enter commands (list_mem, list_self, join, leave, display_suspects, switch <protocol> <mode>, display_protocol, drop_rate <rate>, exit): ")
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		input := scanner.Text()
		parts := strings.Fields(input)
		if len(parts) == 0 {
			continue
		}
		command := parts[0]
		switch command {
		case "list_mem":
			PrintMembershipList(node)
		case "list_self":
			PrintSelf(node)
		case "join":
			Join(node)
		case "leave":
			Leave(node)
			fmt.Println("Node has left the group. Exiting.")
			// return
		case "display_protocol":
			DisplayProtocol(node)
		case "display_suspects":
			DisplaySuspects(node)
		case "switch":
			if len(parts) < 3 {
				fmt.Println("Wrong input. Please type: switch {gossip | ping} {suspect | nosuspect}")
				continue
			}
			protocol := parts[1]
			mode := parts[2]
			Switch(node, protocol, mode)
		case "drop_rate":
			if len(parts) < 2 {
				fmt.Println("Wrong input, please type: drop <rate between 0 and 1>")
				continue
			}
			rate, err := strconv.ParseFloat(parts[1], 64)
			if err != nil || rate < 0 || rate > 1 {
				fmt.Println("Invalid drop rate")
				continue
			}
			node.SetMessageDropRate(rate)
			fmt.Printf("Set drop rate to %.2f\n", rate)
		case "exit":
			os.Truncate("./server/mp2.log", 0)
			return
		default:
			fmt.Println("Unknown command")
		}
	}
}

// Begin: starts the node.
func Begin(n *node.Node) {
	n.LogEvent("INFO", n.SelfID, "Node starting with ID: "+n.SelfID)
	if n.Introducer != "" {
		Join(n)
	} else {
		n.LogEvent("INFO", n.SelfID, "This node is the introducer:")
	}
	go Listen(n)
	DetectFailure(n)
}

// Join:logic for a node joining the group.
func Join(n *node.Node) {
	if n.Introducer == "" {
		fmt.Println("This is the introducer node. Can not join another node.")
		return
	}

	n.Mu.Lock()
	// If the detector is stopped (i.e., after leaving), restart it.
	select {
	case <-n.StopDetector:
		n.StopDetector = make(chan struct{})
		go DetectFailure(n)
	default:
		// Detector is running.
	}

	oldID := n.SelfID
	now := time.Now()
	logMsg := "Joining group via introducer"

	if !n.HasJoined {
		n.MembershipList[oldID] = &models.Member{
			ID:          oldID,
			Status:      models.Alive,
			LastUpdated: now,
			Incarnation: 1,
		}
		n.HasJoined = true
	} else {
		member, exists := n.MembershipList[oldID]
		if !exists {
			member = &models.Member{ID: oldID}
			n.MembershipList[oldID] = member
		}

		logMsg = "Rejoining group via introducer"
		member.Status = models.Alive
		member.LastUpdated = now
		member.Incarnation++
		if timer := member.GetSuspectTimer(); timer != nil {
			timer.Stop()
			member.SetSuspectTimer(nil)
		}

		parts := strings.SplitN(oldID, ":", 3)
		if len(parts) == 3 {
			host, port := parts[0], parts[1]
			timestamp := now.UTC().Format("2006-01-02 15:04:05")
			newID := fmt.Sprintf("%s:%s:%s", host, port, timestamp)
			delete(n.MembershipList, oldID)
			member.ID = newID
			n.MembershipList[newID] = member
			n.SelfID = newID
		}
	}

	currentID := n.SelfID
	n.Mu.Unlock()

	n.LogEvent("INFO", currentID, logMsg)
	joinMessage := models.Message{Type: models.Join, Payload: []byte(currentID)}
	encoded_msg, err1 := utils.Encode(joinMessage)
	addr, err2 := net.ResolveUDPAddr("udp", n.Introducer)
	if err1 != nil {
		n.LogEvent("ERROR", n.SelfID, fmt.Sprintf("Failed to encode join message: %v", err1))
		return
	}
	if err2 != nil {
		n.LogEvent("ERROR", n.SelfID, fmt.Sprintf("Failed to resolve introducer address: %v", err2))
		return
	}
	n.Conn.WriteToUDP(encoded_msg, addr)
	n.LogEvent("INFO: ", n.SelfID, fmt.Sprintf("Sent join request to introducer: %v", n.Introducer))
	fmt.Println("INFO: ", n.SelfID, "Join request sent to introducer:", n.Introducer)
}

// Switch:logic for switching the protocol and suspect mode.
func Switch(n *node.Node, protocol, suspectMode string) {
	if protocol != "ping" && protocol != "gossip" {
		fmt.Println("Invalid protocol: Use 'ping' or 'gossip'.")
		return
	}
	if suspectMode != "suspect" && suspectMode != "nosuspect" {
		fmt.Println("Invalid mode: Use 'suspect' or 'nosuspect'.")
		return
	}

	n.Mu.Lock()

	// Stop current detector.
	if n.StopDetector != nil {
		close(n.StopDetector)
	}

	// Update protocol settings.
	protocolName := "Gossip"
	if protocol == "ping" {
		protocolName = "PingAck"
	}

	n.Protocol = protocolName
	n.UseSus = (suspectMode == "suspect")
	n.StopDetector = make(chan struct{})

	now := time.Now()
	for _, member := range n.MembershipList {
		if member.Status == models.Alive || member.Status == models.Suspect {
			member.LastUpdated = now
		}
	}

	n.Mu.Unlock()

	// Broadcast protocol switch to all nodes.
	n.BroadcastProtocolSwitch(protocolName, n.UseSus)

	// Start new detector.
	go DetectFailure(n)

	fmt.Printf("Switched to %s protocol with %s mode and broadcasted to all nodes.\n",
		protocolName, suspectMode)
}

// DetectFailure: starts the failure detection process based on the current protocol.
func DetectFailure(n *node.Node) {
	n.Mu.Lock()
	if n.Protocol == "PingAck" {
		n.Detector = failuredetector.NewPingAckDetector(n)
	} else {
		n.Detector = failuredetector.NewGossipDetector(n)
	}
	detector := n.Detector
	stopChan := n.StopDetector
	n.Mu.Unlock()

	detector.Run(stopChan)
}

// Listen: listens for incoming UDP messages and processes them and includes possibility of simulating message drops.
func Listen(n *node.Node) {
	buf := make([]byte, 4096)
	for {
		nBytes, _, err := n.Conn.ReadFromUDP(buf)
		if err != nil {
			if strings.Contains(err.Error(), "use of closed network connection") {
				return
			}
			n.LogEvent("ERROR: ", n.SelfID, fmt.Sprintf("Error reading from UDP: %v", err))
			continue
		}

		if rand.Float64() < n.GetMessageDropRate() {
			n.LogEvent("INFO", n.SelfID, "Simulated drop of incoming message")
			continue
		}

		msg, err := utils.Decode(buf[:nBytes])
		if err != nil {
			n.LogEvent("ERROR: ", n.SelfID, fmt.Sprintf("Failed to decode message: %v", err))
			continue
		}

		// Handle protocol switch messages directly at the node level.
		if msg.Type == models.ProtocolSwitch {
			n.HandleProtocolSwitch(msg.Payload)
			continue
		}

		n.Mu.RLock()
		d_ := n.Detector
		n.Mu.RUnlock()

		if d_ != nil {
			d_.HandleMessage(msg)
		}
	}
}

// Leave: handles a node leaving the group.
func Leave(n *node.Node) {
	n.Mu.Lock()
	defer n.Mu.Unlock()
	n.LogEvent("INFO: ", n.SelfID, "Leaving the group.")

	// Stop the failure detector.
	close(n.StopDetector)

	self, ok := n.MembershipList[n.SelfID]
	if ok {
		self.Status = models.Left
		self.LastUpdated = time.Now()
	}

	leaveMessage := models.Message{Type: models.Leave, Payload: []byte(n.SelfID)}
	encoded_msg, _ := utils.Encode(leaveMessage)
	for memberID, member := range n.MembershipList {
		if memberID != n.SelfID && member.Status == models.Alive {
			n.SendMessageToMember(member.ID, encoded_msg)
		}
	}

	// Reset membership list to be empty
	n.MembershipList = make(map[string]*models.Member)
}

// printMembershipList: prints the current membership list at this node.
func PrintMembershipList(n *node.Node) {
	n.Mu.RLock()
	defer n.Mu.RUnlock()
	fmt.Println("Membership List:")
	i := 1
	for id := range n.MembershipList {
		fmt.Printf("%d. ID: %s\n", i, id)
		i++
	}
}

// printSelf: prints the unique ID of this node.
func PrintSelf(n *node.Node) {
	fmt.Printf("Node ID: %s\n", n.SelfID)
}

// DisplayProtocol shows the current protocol and mode of the node.
func DisplayProtocol(n *node.Node) {
	n.Mu.RLock()
	defer n.Mu.RUnlock()
	mode_ := "nosuspect"
	if n.UseSus {
		mode_ = "suspect"
	}
	fmt.Printf("Current Protocol: %s, Mode: %s\n", n.Protocol, mode_)
}

// DisplaySuspects lists all nodes currently marked as "Suspect".
func DisplaySuspects(n *node.Node) {
	n.Mu.RLock()
	defer n.Mu.RUnlock()
	fmt.Println("Suspected Nodes:")
	suspicious := false
	for id, member := range n.MembershipList {
		if member.Status == models.Suspect {
			fmt.Printf("ID: %s, Last Updated: %s\n", id, member.LastUpdated)
			suspicious = true
		}
	}
	if !suspicious {
		fmt.Println("No suspected nodes.")
	}
}
