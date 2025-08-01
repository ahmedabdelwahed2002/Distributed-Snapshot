package asg3

import (
	"log"
	"sync"
)

// The main participant of the distributed snapshot protocol.
// nodes exchange token messages and marker messages among each other.
// Token messages represent the transfer of tokens from one node to another.
// Marker messages represent the progress of the snapshot process. The bulk of
// the distributed protocol is implemented in `HandlePacket` and `StartSnapshot`.

// LocalSnapshot represents the local state of a node at the time of a snapshot.
// It contains the number of tokens at the node, a map of incoming links that have
// received a marker, and a list of in-transit messages that were received before the marker.
type LocalSnapshot struct {
	tokens        int
	recordedLinks map[string]bool
	inTransitMsgs []*MsgSnapshot  
	started       bool 
}

type Node struct {
	sim           *ChandyLamportSim
	id            string
	tokens        int
	outboundLinks map[string]*Link // key = link.dest
	inboundLinks  map[string]*Link // key = link.src

	// TODO: add more fields here (what does each node need to keep track of?)
	
	snapshots   map[int]*LocalSnapshot // snapshotId → local snapshot state (key = snapshotId) -> (value = LocalSnapshot)
	mu sync.Mutex // mutex for synchronizing access to the snapshots map
}

// A unidirectional communication channel between two nodes
// Each link contains an event queue (as opposed to a packet queue)
type Link struct {
	src      string
	dest     string
	msgQueue *Queue
}

func CreateNode(id string, tokens int, sim *ChandyLamportSim) *Node {
	return &Node{
		sim:           sim,
		id:            id,
		tokens:        tokens,
		outboundLinks: make(map[string]*Link),
		inboundLinks:  make(map[string]*Link),
		// TODO: You may need to modify this if you make modifications above
		snapshots: make(map[int]*LocalSnapshot), // ← added (Having a record with id = snapshotId already means that the snapshot has been started) 
	}
}

// Add a unidirectional link to the destination node
func (node *Node) AddOutboundLink(dest *Node) {
	if node == dest {
		return
	}
	l := Link{node.id, dest.id, NewQueue()}
	node.outboundLinks[dest.id] = &l
	dest.inboundLinks[node.id] = &l
}

// Send a message on all of the node's outbound links
func (node *Node) SendToNeighbors(message Message) {
	for _, nodeId := range getSortedKeys(node.outboundLinks) {
		link := node.outboundLinks[nodeId]
		node.sim.logger.RecordEvent(
			node,
			SentMsgRecord{node.id, link.dest, message})
		link.msgQueue.Push(SendMsgEvent{
			node.id,
			link.dest,
			message,
			node.sim.GetReceiveTime()})
	}
}

// Send a number of tokens to a neighbor attached to this node
func (node *Node) SendTokens(numTokens int, dest string) {
	if node.tokens < numTokens {
		log.Fatalf("node %v attempted to send %v tokens when it only has %v\n",
			node.id, numTokens, node.tokens)
	}
	message := Message{isMarker: false, data: numTokens}
	node.sim.logger.RecordEvent(node, SentMsgRecord{node.id, dest, message})
	// Update local state before sending the tokens
	node.tokens -= numTokens
	link, ok := node.outboundLinks[dest]
	if !ok {
		log.Fatalf("Unknown dest ID %v from node %v\n", dest, node.id)
	}

	link.msgQueue.Push(SendMsgEvent{
		node.id,
		dest,
		message,
		node.sim.GetReceiveTime()})
}

func (node *Node) HandlePacket(src string, message Message) {
	// TODO: Write this method


	if message.isMarker {
		snapshotId := message.data
		snap, exists := node.snapshots[snapshotId]
		// If there is no such snapshot then create it (first marker to arrive to this node)
		if !exists {
			node.StartSnapshot(snapshotId)
			snap = node.snapshots[snapshotId]
		}

		snap.recordedLinks[src] = true

		// Check if all inbound links have now received the marker
		allReceived := true
		for _, received := range snap.recordedLinks {
			if !received {
				allReceived = false
				break
			}
		}

		if allReceived {
			node.sim.NotifyCompletedSnapshot(node.id, snapshotId)
		}

	} else {
		node.mu.Lock()
		// Normal token message
		node.tokens += message.data

		// Check for in-transit messages for any started snapshot
		// THIS FOR LOOP SYNTAX IS PROVIDED BY THE HELP OF CHAT GPT (JUST IN SYNTAX) 
		for _, snap := range node.snapshots {
			if snap.started {
				if received, ok := snap.recordedLinks[src]; ok && !received {
					// Still recording on this link → message is in-transit
					msgCopy := message
					snap.inTransitMsgs = append(snap.inTransitMsgs, &MsgSnapshot{
						src:     src,
						dest:    node.id,
						message: msgCopy,
					})
				}
			}
		}
		node.mu.Unlock()
	}

}

func (node *Node) StartSnapshot(snapshotId int) {

	node.mu.Lock()
	defer node.mu.Unlock()
	// ToDo: Write this method
	if snap, ok := node.snapshots[snapshotId]; ok && snap.started {
		// Snapshot already started
		return
	}
	// Create a new snapshot state for this node for this exact snapshotId
	// and mark it as started
	snapshot := &LocalSnapshot{
		tokens:        node.tokens,
		recordedLinks: make(map[string]bool),
		inTransitMsgs: []*MsgSnapshot{},
		started:       true,
	}
	// Initialize the recordedLinks map for this snapshot
	// Mark all inbound links as not having received the marker yet
	for from := range node.inboundLinks {
		snapshot.recordedLinks[from] = false
	}
	node.snapshots[snapshotId] = snapshot
	node.SendToNeighbors(Message{isMarker: true, data: snapshotId})
}




// ALL COMMENTS ARE WRITTEN BY ME (AHMED ABDELWAHED ID: 7367)
// I HAVE GOT SOME HELP FROM CHAT GPT (JUST IN SYNTAX), INCLUDING HOW TO DEFINE LOCALSNAPSHOTS STRUCT
// BY PROVIDING IT THE DETAILED PROMPT EX(I NEED A STRUCT IN GO LANG THAT HAS FOLLOWING PARAMS ..... & SHOW HOW TO INITIALIZE AN OBJECT FROM THIS STRUCT)
// AS WELL AS I GOT THE FOR LOOP AND IF CONDITIONAL SYNTAX FROM CHAT GPT
// the name mu as well is proposed by gpt as I asked for the syntax to declare a lock