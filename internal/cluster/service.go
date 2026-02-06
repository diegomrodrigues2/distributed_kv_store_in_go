package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/storage"
)

type ClusterState string

const (
	StateFollower  ClusterState = "FOLLOWER"
	StateCandidate ClusterState = "CANDIDATE"
	StateLeader    ClusterState = "LEADER"
	StateElection  ClusterState = "ELECTION"
	StateFailed    ClusterState = "FAILED"
)

type ClusterService struct {
	nodeID        string
	config        *models.Config
	storage       *storage.StorageService
	state         ClusterState
	currentLeader string
	currentTerm   int // Term for fencing
	mu            sync.RWMutex
	lastHeartbeat time.Time
}

func NewClusterService(nodeID string, config *models.Config, storage *storage.StorageService) *ClusterService {
	return &ClusterService{
		nodeID:  nodeID,
		config:  config,
		storage: storage,
		state:   StateFollower,
	}
}

func (c *ClusterService) Start() {
	go c.runElectionTimer()
	go c.runHeartbeat()
}

func (c *ClusterService) runElectionTimer() {
	for {
		timeout := time.Duration(c.config.ElectionTimeout+rand.Intn(c.config.ElectionTimeout)) * time.Millisecond
		time.Sleep(timeout)

		c.mu.RLock()
		if c.state != StateLeader && time.Since(c.lastHeartbeat) > timeout {
			c.mu.RUnlock()
			c.transitionToElection()
		} else {
			c.mu.RUnlock()
		}
	}
}

func (c *ClusterService) transitionToElection() {
	c.mu.Lock()
	if c.state == StateElection {
		c.mu.Unlock()
		return
	}
	c.state = StateElection
	log.Printf("[Cluster] %s: State transition to ELECTION", c.nodeID)
	c.mu.Unlock()

	// After a short delay, try to become candidate
	time.Sleep(100 * time.Millisecond)
	c.startElection()
}

func (c *ClusterService) startElection() {
	c.mu.Lock()
	c.state = StateCandidate
	c.currentTerm++
	log.Printf("[Cluster] %s: Starting election as candidate for term %d", c.nodeID, c.currentTerm)
	c.mu.Unlock()

	votes := 1 // Vote for self
	var voteMu sync.Mutex

	var wg sync.WaitGroup
	for _, node := range c.config.Nodes {
		if node.ID == c.nodeID {
			continue
		}

		wg.Add(1)
		go func(n models.Node) {
			defer wg.Done()
			if c.requestVote(n) {
				voteMu.Lock()
				votes++
				voteMu.Unlock()
			}
		}(node)
	}

	wg.Wait()

	if votes >= c.config.QuorumSize {
		c.mu.Lock()
		c.state = StateLeader
		c.currentLeader = c.nodeID
		c.updateNodeRole(c.nodeID, "leader")
		log.Printf("[Cluster] %s: Elected LEADER with %d votes for term %d", c.nodeID, votes, c.currentTerm)
		c.mu.Unlock()
		c.BroadcastHeartbeat()
		go c.notifyLoadBalancer()
	} else {
		c.mu.Lock()
		c.state = StateFollower
		c.mu.Unlock()
	}
}

func (c *ClusterService) requestVote(peer models.Node) bool {
	c.mu.RLock()
	term := c.currentTerm
	scn := c.storage.GetCurrentSCN()
	c.mu.RUnlock()

	url := fmt.Sprintf("http://%s/internal/vote?candidate=%s&term=%d&scn=%d", peer.Address, c.nodeID, term, scn)
	resp, err := http.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (c *ClusterService) runHeartbeat() {
	for {
		time.Sleep(200 * time.Millisecond)
		c.mu.RLock()
		isLeader := c.state == StateLeader
		c.mu.RUnlock()

		if isLeader {
			c.BroadcastHeartbeat()
		}
	}
}

func (c *ClusterService) BroadcastHeartbeat() {
	c.mu.RLock()
	term := c.currentTerm
	c.mu.RUnlock()

	for _, node := range c.config.Nodes {
		if node.ID == c.nodeID {
			continue
		}
		go c.sendHeartbeat(node, term)
	}
}

func (c *ClusterService) sendHeartbeat(peer models.Node, term int) {
	url := fmt.Sprintf("http://%s/internal/heartbeat?leader=%s&term=%d", peer.Address, c.nodeID, term)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		return
	}
	resp.Body.Close()
}

func (c *ClusterService) HandleHeartbeat(leaderID string, term int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Fencing: ignore heartbeats from old terms
	if term < c.currentTerm {
		log.Printf("[Cluster] %s: Ignoring heartbeat from old leader %s (term %d < our %d)", c.nodeID, leaderID, term, c.currentTerm)
		return false
	}

	// Update term if we see a higher one
	if term > c.currentTerm {
		c.currentTerm = term
	}

	c.lastHeartbeat = time.Now()

	// If leader changes or we are in a different term, we might need a catchup
	needsCatchup := leaderID != c.currentLeader || term > c.currentTerm

	c.currentLeader = leaderID
	c.state = StateFollower
	c.updateNodeRole(leaderID, "leader")
	c.updateNodeRole(c.nodeID, "follower")

	// Demote others to follower (simplified)
	for _, n := range c.config.Nodes {
		if n.ID != leaderID && n.ID != c.nodeID {
			c.updateNodeRole(n.ID, "follower")
		}
	}

	if needsCatchup {
		go c.performCatchup(leaderID)
	}

	c.currentTerm = term
	return true
}

func (c *ClusterService) performCatchup(leaderID string) {
	c.mu.RLock()
	currentSCN := c.storage.GetCurrentSCN()
	var leaderAddr string
	for _, n := range c.config.Nodes {
		if n.ID == leaderID {
			leaderAddr = n.Address
			break
		}
	}
	c.mu.RUnlock()

	if leaderAddr == "" {
		return
	}

	log.Printf("[Cluster] %s: Performing catchup from leader %s (from SCN %d)", c.nodeID, leaderID, currentSCN)
	url := fmt.Sprintf("http://%s/internal/catchup?from_scn=%d", leaderAddr, currentSCN)
	resp, err := http.Get(url)
	if err != nil {
		log.Printf("[Cluster] %s: Catchup failed: %v", c.nodeID, err)
		return
	}
	defer resp.Body.Close()

	var records []models.Record
	if err := json.NewDecoder(resp.Body).Decode(&records); err != nil {
		return
	}

	for _, rec := range records {
		c.storage.Put(rec.Key, rec.Value, rec.Version, rec.SCN)
	}
	log.Printf("[Cluster] %s: Catchup complete. Applied %d records.", c.nodeID, len(records))
}

func (c *ClusterService) Replicate(record models.Record) bool {
	c.mu.RLock()
	term := c.currentTerm
	c.mu.RUnlock()

	var wg sync.WaitGroup
	acks := 1 // we already saved it
	var ackMu sync.Mutex

	for _, node := range c.config.Nodes {
		if node.ID == c.nodeID {
			continue
		}

		wg.Add(1)
		go func(n models.Node) {
			defer wg.Done()
			if c.sendToPeer(n, record, term) {
				ackMu.Lock()
				acks++
				ackMu.Unlock()
			}
		}(node)
	}

	done := make(chan bool)
	go func() {
		wg.Wait()
		done <- true
	}()

	select {
	case <-done:
		return acks >= c.config.QuorumSize
	case <-time.After(2 * time.Second):
		return acks >= c.config.QuorumSize
	}
}

func (c *ClusterService) sendToPeer(peer models.Node, record models.Record, term int) bool {
	url := fmt.Sprintf("http://%s/internal/replicate?term=%d", peer.Address, term)
	data, _ := json.Marshal(record)
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (c *ClusterService) BroadcastStateChange(state ClusterState) {
	for _, node := range c.config.Nodes {
		if node.ID == c.nodeID {
			continue
		}
		go func(n models.Node) {
			url := fmt.Sprintf("http://%s/internal/state?state=%s", n.Address, state)
			resp, err := http.Post(url, "application/json", nil)
			if err == nil {
				resp.Body.Close()
			}
		}(node)
	}
}

func (c *ClusterService) SetState(state ClusterState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	log.Printf("[Cluster] %s: Manually set state to %s", c.nodeID, state)
	c.state = state

	role := "follower"
	if state == StateLeader {
		role = "leader"
	}
	c.updateNodeRole(c.nodeID, role)
}

func (c *ClusterService) updateNodeRole(nodeID string, role string) {
	// Assumes lock is held or caller knows what they are doing
	// In Raft, we usually only care about our own role and the leader,
	// but for the status report we sync the whole list.
	for i, n := range c.config.Nodes {
		if n.ID == nodeID {
			c.config.Nodes[i].Role = role
			break
		}
	}
}

func (c *ClusterService) HandleVoteRequest(candidateID string, candidateTerm int, candidateSCN int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Vote granted if:
	// 1. Candidate's term is >= ours
	// 2. Candidate's SCN is >= ours (they have up-to-date or newer data)
	if candidateTerm >= c.currentTerm && candidateSCN >= c.storage.GetCurrentSCN() {
		c.currentTerm = candidateTerm
		c.lastHeartbeat = time.Now() // Reset timer as we found a possible leader
		return true
	}
	return false
}

func (c *ClusterService) GetState() ClusterState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

func (c *ClusterService) GetNodes() []models.Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.config.Nodes
}

func (c *ClusterService) AddNode(node models.Node) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, n := range c.config.Nodes {
		if n.ID == node.ID {
			c.config.Nodes[i] = node
			return
		}
	}
	c.config.Nodes = append(c.config.Nodes, node)
	log.Printf("[Cluster] %s: Added node %s (%s)", c.nodeID, node.ID, node.Address)
}

func (c *ClusterService) RemoveNode(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, n := range c.config.Nodes {
		if n.ID == nodeID {
			c.config.Nodes = append(c.config.Nodes[:i], c.config.Nodes[i+1:]...)
			log.Printf("[Cluster] %s: Removed node %s", c.nodeID, nodeID)
			return
		}
	}
}

func (c *ClusterService) GetConfig() *models.Config {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.config
}

func (c *ClusterService) BroadcastConfig(operation string, data interface{}) {
	payload := struct {
		Operation string      `json:"operation"`
		Data      interface{} `json:"data"`
	}{
		Operation: operation,
		Data:      data,
	}

	jsonData, _ := json.Marshal(payload)

	for _, node := range c.config.Nodes {
		if node.ID == c.nodeID {
			continue
		}

		go func(n models.Node) {
			url := fmt.Sprintf("http://%s/internal/config-update", n.Address)
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(jsonData))
			if err == nil {
				resp.Body.Close()
			}
		}(node)
	}
}

func (c *ClusterService) GetTerm() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.currentTerm
}

func (c *ClusterService) GetLeader() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.currentLeader
}

func (c *ClusterService) notifyLoadBalancer() {
	c.mu.RLock()
	lbNodes := c.config.LoadBalancerNodes
	nodeID := c.nodeID
	// Find our own address to send to LB
	var myAddr string
	for _, n := range c.config.Nodes {
		if n.ID == nodeID {
			myAddr = n.Address
			break
		}
	}
	c.mu.RUnlock()

	if len(lbNodes) == 0 {
		log.Printf("[Cluster] %s: No Load Balancer nodes configured, skipping notification", nodeID)
		return
	}

	log.Printf("[Cluster] %s: Notifying Load Balancer cluster of new leader status at %s", nodeID, myAddr)

	// Create the rule that redirects writes to us
	// Pattern: /records*
	// Methods: POST, PUT, DELETE
	rule := struct {
		ID          string   `json:"id"`
		Methods     []string `json:"methods"`
		Pattern     string   `json:"pattern"`
		ResourceIDs []string `json:"resource_ids"`
	}{
		ID:          "dkv-writes",
		Methods:     []string{"POST", "PUT", "DELETE"},
		Pattern:     "/records*",
		ResourceIDs: []string{nodeID}, // LB should map this ID to our address if it knows it, or we might need to add/update the resource too.
	}

	// First, ensure the LB knows about us as a resource
	resource := struct {
		ID      string `json:"id"`
		Address string `json:"address"`
	}{
		ID:      nodeID,
		Address: "http://" + myAddr, // Assuming HTTP
	}

	maxRetries := 5
	retryDelay := 2 * time.Second

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if attempt > 1 {
			log.Printf("[Cluster] %s: Retry attempt %d to notify LB cluster (waiting %v)...", nodeID, attempt, retryDelay)
			time.Sleep(retryDelay)
		}

		for _, lb := range lbNodes {
			// Sync Resource first
			resUrl := fmt.Sprintf("http://%s/admin/sync-resource", lb.Address)
			resData, _ := json.Marshal(resource)
			resp, err := http.Post(resUrl, "application/json", bytes.NewBuffer(resData))
			if err != nil {
				log.Printf("[Cluster] %s: Error connecting to LB %s: %v", nodeID, lb.ID, err)
				continue
			}
			if resp.StatusCode != http.StatusOK {
				log.Printf("[Cluster] %s: LB %s returned error %d during resource sync", nodeID, lb.ID, resp.StatusCode)
				resp.Body.Close()
				continue
			}
			resp.Body.Close()

			// Then sync Rule
			ruleUrl := fmt.Sprintf("http://%s/admin/sync-rule", lb.Address)
			ruleData, _ := json.Marshal(rule)
			resp, err = http.Post(ruleUrl, "application/json", bytes.NewBuffer(ruleData))
			if err != nil {
				log.Printf("[Cluster] %s: Error sending rule to LB %s: %v", nodeID, lb.ID, err)
				continue
			}
			defer resp.Body.Close()

			if resp.StatusCode == http.StatusOK {
				log.Printf("[Cluster] %s: Successfully updated Load Balancer %s as leader", nodeID, lb.ID)
				return // Success!
			}
			log.Printf("[Cluster] %s: LB %s returned error %d during rule sync", nodeID, lb.ID, resp.StatusCode)
		}
	}

	log.Printf("[Cluster] %s: [CRITICAL] Failed to notify any Load Balancer node after %d attempts. Traffic might not reach the new leader.", nodeID, maxRetries)
}
