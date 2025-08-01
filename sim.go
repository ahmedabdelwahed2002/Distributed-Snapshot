package asg3

import (
	"log"
	"math/rand"
	"sync"
)

// Max random delay added to packet delivery
const maxDelay = 5
// WaitGroups for each snapshot (key = snapshot ID)
var waitGroups = make(map[int]*sync.WaitGroup)
var waitGroupsMu sync.Mutex // Protects access to waitGroups map
type ChandyLamportSim struct {
	time           int
	nextSnapshotId int
	nodes          map[string]*Node // key = node ID
	logger         *Logger
	// TODO: You can add more fields here.
	mutex          sync.Mutex
	completedSnapshots map[int]map[string]bool
}

func NewSimulator() *ChandyLamportSim {
	return &ChandyLamportSim{
		time:           0,
		nextSnapshotId: 0,
		nodes:          make(map[string]*Node),
		logger:         NewLogger(),
		// ToDo: you may need to modify this if you modify the above struct
		completedSnapshots: make(map[int]map[string]bool),
	}
}

// Add a node to this simulator with the specified number of starting tokens
func (sim *ChandyLamportSim) AddNode(id string, tokens int) {
	node := CreateNode(id, tokens, sim)
	sim.nodes[id] = node
}

// Add a unidirectional link between two nodes
func (sim *ChandyLamportSim) AddLink(src string, dest string) {
	node1, ok1 := sim.nodes[src]
	node2, ok2 := sim.nodes[dest]
	if !ok1 {
		log.Fatalf("Node %v does not exist\n", src)
	}
	if !ok2 {
		log.Fatalf("Node %v does not exist\n", dest)
	}
	node1.AddOutboundLink(node2)
}

func (sim *ChandyLamportSim) ProcessEvent(event interface{}) {
	switch event := event.(type) {
	case PassTokenEvent:
		src := sim.nodes[event.src]
		src.SendTokens(event.tokens, event.dest)
	case SnapshotEvent:
		sim.StartSnapshot(event.nodeId)
	default:
		log.Fatal("Error unknown event: ", event)
	}
}

// Advance the simulator time forward by one step and deliver at most one packet per node
func (sim *ChandyLamportSim) Tick() {
	sim.time++
	sim.logger.NewEpoch()
	// Note: to ensure deterministic ordering of packet delivery across the nodes,
	// we must also iterate through the nodes and the links in a deterministic way
	for _, nodeId := range getSortedKeys(sim.nodes) {
		node := sim.nodes[nodeId]
		for _, dest := range getSortedKeys(node.outboundLinks) {
			link := node.outboundLinks[dest]
			// Deliver at most one packet per node at each time step to
			// establish total ordering of packet delivery to each node
			if !link.msgQueue.Empty() {
				e := link.msgQueue.Peek().(SendMsgEvent)
				if e.receiveTime <= sim.time {
					link.msgQueue.Pop()
					sim.logger.RecordEvent(
						sim.nodes[e.dest],
						ReceivedMsgRecord{e.src, e.dest, e.message})
					sim.nodes[e.dest].HandlePacket(e.src, e.message)
					break
				}
			}
		}
	}
}

// Return the receive time of a message after adding a random delay.
// Note: At each time step, only one message is delivered to a destination.
// This means that the message may be received *after* the time step returned in this function.
// See the clarification in the document of the assignment
func (sim *ChandyLamportSim) GetReceiveTime() int {
	return sim.time + 1 + rand.Intn(maxDelay)
}

func (sim *ChandyLamportSim) StartSnapshot(nodeId string) {
	sim.mutex.Lock() // protect the nextSnapshotId variable
	snapshotId := sim.nextSnapshotId
	sim.nextSnapshotId++
	sim.mutex.Unlock()

	sim.logger.RecordEvent(sim.nodes[nodeId], StartSnapshotRecord{nodeId, snapshotId})

	// Create and store the wait group for this snapshot
	waitGroupsMu.Lock()
	wg := &sync.WaitGroup{}
	wg.Add(len(sim.nodes)) // one for each node
	waitGroups[snapshotId] = wg
	waitGroupsMu.Unlock()

	// Initiate the snapshot on the specified node
	sim.nodes[nodeId].StartSnapshot(snapshotId)
}

func (sim *ChandyLamportSim) NotifyCompletedSnapshot(nodeId string, snapshotId int) {
	sim.logger.RecordEvent(sim.nodes[nodeId], EndSnapshotRecord{nodeId, snapshotId})

	waitGroupsMu.Lock()
	if wg, ok := waitGroups[snapshotId]; ok {
		wg.Done()
	}
	waitGroupsMu.Unlock()
}

func (sim *ChandyLamportSim) CollectSnapshot(snapshotId int) *GlobalSnapshot {
	waitGroupsMu.Lock()
	wg := waitGroups[snapshotId]
	waitGroupsMu.Unlock()

	wg.Wait()

	snap := GlobalSnapshot{
		id:       snapshotId,
		tokenMap: make(map[string]int),
		messages: make([]*MsgSnapshot, 0),
	}

	for _, node := range sim.nodes {
		node.mu.Lock()
		localSnap, ok := node.snapshots[snapshotId]
		if ok {
			snap.tokenMap[node.id] = localSnap.tokens
			for _, msg := range localSnap.inTransitMsgs {
                snap.messages = append(snap.messages, msg)
            }
		}
		node.mu.Unlock()
	}

	return &snap
}

// ALL COMMENTS ARE WRITTEN BY ME (AHMED ABDELWAHED ID: 7367)
// I HAVE GOT SOME HELP FROM CHAT GPT (JUST IN SYNTAX), INCLUDING HOW TO DEFINE LOCALSNAPSHOTS STRUCT
// BY PROVIDING IT THE DETAILED PROMPT EX(I NEED A STRUCT IN GO LANG THAT HAS FOLLOWING PARAMS ..... & SHOW HOW TO INITIALIZE AN OBJECT FROM THIS STRUCT)
// AS WELL AS I GOT THE FOR LOOP AND IF CONDITIONAL SYNTAX FROM CHAT GPT