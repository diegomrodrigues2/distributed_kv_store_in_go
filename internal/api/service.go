package api

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/cluster"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/storage"
)

type Server struct {
	nodeID  string
	storage *storage.StorageService
	cluster *cluster.ClusterService
}

func NewServer(nodeID string, s *storage.StorageService, c *cluster.ClusterService) *Server {
	return &Server{
		nodeID:  nodeID,
		storage: s,
		cluster: c,
	}
}

func (s *Server) Start(address string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/records", s.handleRecords)
	mux.HandleFunc("/records/", s.handleGetRecord)
	mux.HandleFunc("/internal/replicate", s.handleInternalReplicate)
	mux.HandleFunc("/internal/heartbeat", s.handleInternalHeartbeat)
	mux.HandleFunc("/internal/vote", s.handleInternalVote)
	mux.HandleFunc("/internal/state", s.handleInternalStateChange)
	mux.HandleFunc("/internal/catchup", s.handleInternalCatchup)
	mux.HandleFunc("/internal/config-update", s.handleInternalConfigUpdate)
	mux.HandleFunc("/status", s.handleStatus)

	// Admin APIs
	mux.HandleFunc("/admin/nodes", s.handleAdminNodes)
	mux.HandleFunc("/admin/config", s.handleAdminConfig)
	mux.HandleFunc("/admin/storage", s.handleAdminStorage)
	mux.HandleFunc("/health", s.handleHealth)

	log.Printf("[API] %s: Server starting on %s", s.nodeID, address)
	return http.ListenAndServe(address, mux)
}

func (s *Server) handleRecords(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if s.cluster.GetState() != cluster.StateLeader {
		leaderID := s.cluster.GetLeader()
		http.Error(w, "Not leader. Redirect to "+leaderID, http.StatusTemporaryRedirect)
		return
	}

	var req struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// 1. Increment SCN (logical clock)
	scn := s.storage.GetCurrentSCN() + 1

	// 2. Determine version
	version := 1
	if existing, ok := s.storage.Get(req.Key); ok {
		version = existing.Version + 1
	}

	record := models.Record{
		Key:     req.Key,
		Value:   req.Value,
		Version: version,
		SCN:     scn,
	}

	// 3. Local write
	if err := s.storage.Put(record.Key, record.Value, record.Version, record.SCN); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// 4. Quorum replication
	if ok := s.cluster.Replicate(record); !ok {
		http.Error(w, "Failed to reach quorum", http.StatusServiceUnavailable)
		return
	}

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(record)
}

func (s *Server) handleGetRecord(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/records/")
	if key == "" {
		http.Error(w, "Key required", http.StatusBadRequest)
		return
	}

	rec, ok := s.storage.Get(key)
	if !ok {
		http.Error(w, "Not found", http.StatusNotFound)
		return
	}

	json.NewEncoder(w).Encode(rec)
}

func (s *Server) handleInternalReplicate(w http.ResponseWriter, r *http.Request) {
	termStr := r.URL.Query().Get("term")
	// Convert term string to int (omitted for brevity, should be robust)
	var term int
	fmt.Sscanf(termStr, "%d", &term)

	// Fencing check
	if term < s.cluster.GetTerm() {
		log.Printf("[API] %s: Rejecting replication from old leader (term %d < our %d)", s.nodeID, term, s.cluster.GetTerm())
		http.Error(w, "Old term", http.StatusForbidden)
		return
	}

	var record models.Record
	if err := json.NewDecoder(r.Body).Decode(&record); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	log.Printf("[API] %s: Internal replicating key %s (SCN: %d)", s.nodeID, record.Key, record.SCN)
	if err := s.storage.Put(record.Key, record.Value, record.Version, record.SCN); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleInternalHeartbeat(w http.ResponseWriter, r *http.Request) {
	leaderID := r.URL.Query().Get("leader")
	termStr := r.URL.Query().Get("term")
	var term int
	fmt.Sscanf(termStr, "%d", &term)

	if ok := s.cluster.HandleHeartbeat(leaderID, term); !ok {
		http.Error(w, "Old term", http.StatusForbidden)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleInternalVote(w http.ResponseWriter, r *http.Request) {
	candidateID := r.URL.Query().Get("candidate")
	termStr := r.URL.Query().Get("term")
	scnStr := r.URL.Query().Get("scn")

	var term int
	var scn int64
	fmt.Sscanf(termStr, "%d", &term)
	fmt.Sscanf(scnStr, "%d", &scn)

	if ok := s.cluster.HandleVoteRequest(candidateID, term, scn); ok {
		w.WriteHeader(http.StatusOK)
		return
	}
	http.Error(w, "Vote denied", http.StatusForbidden)
}

func (s *Server) handleInternalStateChange(w http.ResponseWriter, r *http.Request) {
	state := cluster.ClusterState(r.URL.Query().Get("state"))
	log.Printf("[API] %s: Synchronized state change to %s", s.nodeID, state)
	s.cluster.SetState(state)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleInternalCatchup(w http.ResponseWriter, r *http.Request) {
	fromSCNStr := r.URL.Query().Get("from_scn")
	var fromSCN int64
	fmt.Sscanf(fromSCNStr, "%d", &fromSCN)

	// Fetch records after fromSCN
	records := s.storage.GetRecordsAfter(fromSCN)
	json.NewEncoder(w).Encode(records)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"node_id": s.nodeID,
		"state":   s.cluster.GetState(),
		"leader":  s.cluster.GetLeader(),
		"term":    s.cluster.GetTerm(),
		"scn":     s.storage.GetCurrentSCN(),
		"nodes":   s.cluster.GetNodes(),
	}
	json.NewEncoder(w).Encode(status)
}

func (s *Server) handleAdminNodes(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		json.NewEncoder(w).Encode(s.cluster.GetNodes())
	case http.MethodPost:
		var node models.Node
		if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.cluster.AddNode(node)
		go s.cluster.BroadcastConfig("add_node", node)
		w.WriteHeader(http.StatusAccepted)
	case http.MethodDelete:
		nodeID := r.URL.Query().Get("id")
		if nodeID == "" {
			http.Error(w, "Node ID required", http.StatusBadRequest)
			return
		}
		s.cluster.RemoveNode(nodeID)
		go s.cluster.BroadcastConfig("remove_node", nodeID)
		w.WriteHeader(http.StatusAccepted)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleAdminConfig(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(s.cluster.GetConfig())
}

func (s *Server) handleAdminStorage(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(s.storage.GetStorageMeta())
}

func (s *Server) handleInternalConfigUpdate(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Operation string          `json:"operation"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	log.Printf("[API] %s: Received internal config update: %s", s.nodeID, payload.Operation)

	switch payload.Operation {
	case "add_node":
		var node models.Node
		json.Unmarshal(payload.Data, &node)
		s.cluster.AddNode(node)
	case "remove_node":
		var nodeID string
		json.Unmarshal(payload.Data, &nodeID)
		s.cluster.RemoveNode(nodeID)
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}
