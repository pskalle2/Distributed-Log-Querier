package main

import (
	"g78-mp2/node"
	"bufio"
	"fmt"
	"flag"
	"log"
	//"math/rand"
	"net"
	"os"
	"strings"
	"strconv"
	"time"
	//"sync"
)

/* Entry point for the daemon, this is responsible for initializing the node and setting 
up the writing to the log file.
*/

func main() {
	//Setting up ports and command line arguments for the user
	port_ := flag.Int("port", 4300, "Listening port number")
	introducerAddr_ := flag.String("introducer", "", "Introducer address")
	flag.Parse()

	// Set up logging to a file in our directory
	flags_ := os.O_APPEND | os.O_CREATE | os.O_WRONLY
	permissions_ := os.FileMode(0666)
	logFile, err := os.OpenFile("mp2.log", flags_, permissions_)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}
	defer logFile.Close()
	logger := log.New(logFile, "", log.LstdFlags) //reroute logger to the log file rather than console

	// Create and start the node
	node, err := CreateNewNode(logger, *introducerAddr_, *port_)
	if err != nil {
		logger.Fatalf("Failed to create node: %v", err)
	}
	go node.Start()
	inputHandler(node)
}

//  Initializes a new Node with the given logger, introducer address, and port.
func CreateNewNode(logger *log.Logger, introducer string, port int) (*Node, error) {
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
	selfID := fmt.Sprintf("%s:%d:%s", getOutboundIP(), port, timestamp)
	node := &node.Node{
		membershipList: make(map[string]*Member),
		selfId: selfID,
		introducer: introducer,
		conn: conn_,
		logger: logger,
		protocol: "Gossip",
		stopDetector: make(chan struct{}),
	}
	node.membershipList[selfID] = &Member{ID: selfId, Status: Alive, LastUpdated: time.Now()}
	return node, nil
}

func inputHandler(node *Node) {
	fmt.Println("Enter commands (list_mem, list_self, join, leave, display_suspects, switch <protocol> <mode>, display_protocol, drop_rate <rate>): ")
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
			node.PrintMembershipList()
		case "list_self":
			node.PrintSelf()
		case "join":
			node.Join()
		case "leave":
			node.Leave()
			fmt.Println("Node has left the group. Exiting.")
			return
		case "display_protocol":
			node.DisplayProtocol()
		case "display_suspects":
			node.DisplaySuspects()
		case "switch":
			if len(parts) > 3 {
				fmt.Println("Wrong input. Please type: switch {gossip | ping} {suspect | nosuspect}")
				continue
			}
			protocol := parts[1]
			mode := parts[2]
			node.Switch(protocol, mode)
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
			node.SetDropRate(rate)
			fmt.Printf("Set drop rate to %.2f\n", rate)
		default:
			fmt.Println("Unknown command")
		}
	}
}

func (n *Node) Begin() {
	n.logEvent("Node starting with ID: " + n.selfId)
	if n.introducer != "" {
		n.Join()
	} else {
		n.logEvent("This node is the introducer:", n.selfID)
	}
	go n.listen()
	n.DetectFailure()
}

func (n *Node) Join() {
	if n.introducer == "" {
		fmt.Println("This is the introducer node. Can not join another node.")
		return
	}
	joinMessage := Message{Type: Join, Payload: []byte(n.selfId)}
	encoded_msg, err1 := encode(joinMessage)
	addr, err2 := net.ResolveUDPAddr("udp", n.introducer)
	if err2 != nil {
		n.logEvent("ERROR", n.selfID, fmt.Sprintf("Failed to resolve introducer address: %v", err2))
		return
	}
	n.conn.WriteToUDP(encoded_msg, addr)
	n.logEvent("INFO: ", n.selfID, fmt.Sprintf("Sent join request to introducer: %v", n.introducer))
	fmt.Println("INFO: ", n.selfID,"Join request sent to introducer:", n.introducer)
}

func (n *Node) Listen() {
	buf := make([]byte, 1024)
	for {
		nBytes, _, err := n.conn.ReadFromUDP(buf)
		if err != nil {
			if strings.Contains(err.Error(), "use of closed network connection") {
				return
			}
			n.logEvent("ERROR: ", n.selfId, fmt.Sprintf("Error reading from UDP: %v", err))
			continue
		}
		msg, err := decode(buf[:nBytes])
		if err != nil {
			n.logEvent("ERROR: ", n.selfId, fmt.Sprintf("Failed to decode message: %v", err))
			continue
		}
		n.mu.RLock()
		d_ := n.detector
		n.mu.RUnlock()
		if d_ != nil {
			d_.HandleMessage(msg)
		}
	}
}

func (n *Node) Switch(protocol, suspectMode string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if protocol != "ping" && protocol != "gossip" {
		fmt.Println("Invalid protocol: Use 'ping' or 'gossip'.")
		return
	}
	if suspectMode != "suspect" && suspectMode != "nosuspect" {
		fmt.Println("Invalid mode: Use 'suspect' or 'nosuspect'.")
		return
	}
	close(n.stopDetector)
	if protocol == "ping" {
		n.protocol = "PingAck"
	} else {
		n.protocol = "Gossip"
	}
	n.useSuspicion = (suspectMode == "suspect")
	n.stopDetector = make(chan struct{})
	go n.DetectFailure()
	fmt.Printf("Switched to %s protocol with %s mode.\n", n.protocol, suspectMode)
}

func (n *Node) DetectFailure() {
	n.mu.Lock()
	if n.protocol == "PingAck" {
		n.detector = NewPingAckDetector(n)
	} else {
		n.detector = NewGossipDetector(n)
	}
	n.mu.Unlock()
	go n.detector.Start(n.stopDetector)
}

func (n *Node) Leave() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.logEvent("INFO: ", n.selfId, "Leaving the group.")
	if self, ok := n.membershipList[n.selfId]; ok {
		self.Status = Left
		self.LastUpdated = time.Now()
	}
	leaveMessage := Message{Type: Leave, Payload: []byte(n.selfId)}
	encoded_msg, _ := encode(leaveMessage)
	for memberID, member := range n.membershipList {
		if memberID != n.selfId && member.Status == Alive {
			n.sendMessageToMember(encoded_msg, member.Addr)
		}
	}
	close(n.stopDetector)
	n.conn.Close()
}

func (n *Node) PrintMembershipList() {
	n.mu.RLock()
	defer n.mu.RUnlock()
	fmt.Println("Membership List:")
	for id, member := range n.membershipList {
		fmt.Printf("ID: %s, Status: %s, Last Updated: %s\n", id, member.Status, member.LastUpdated)
	}
}

func (n *Node) PrintSelf() {
	fmt.Printf("Node ID: %s\n", n.selfId)
}

func (n *Node) DisplayProtocol() {
	n.mu.RLock()
	defer n.mu.RUnlock()
	mode_ := "nosuspect"
	if n.useSuspicion {
		mode_ = "suspect"
	}
	fmt.Printf("Current Protocol: %s, Mode: %s\n", n.protocol, mode_)
}

func (n *Node) DisplaySuspects() {
	n.mu.RLock()
	defer n.mu.RUnlock()
	fmt.Println("Suspected Nodes:")
	suspicious := false
	for id, member := range n.membershipList {
		if member.Status == Suspect {
			fmt.Printf("ID: %s, Last Updated: %s\n", id, member.LastUpdated)
			suspicious = true
		}
	}
	if !suspicious {
		fmt.Println("No suspected nodes.")
	}
}