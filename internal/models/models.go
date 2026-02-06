package models

import "time"

type Record struct {
	Key     string    `json:"key"`
	Value   string    `json:"value"`
	Version int       `json:"version"`
	SCN     int64     `json:"scn"`
	Created time.Time `json:"created"`
}

type Node struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Role    string `json:"role"` // leader, follower, candidate
}

type Config struct {
	CurrentNodeID     string `json:"current_node_id"`
	Nodes             []Node `json:"nodes"`
	QuorumSize        int    `json:"quorum_size"`
	StoragePath       string `json:"storage_path"`
	FlushInterval     int    `json:"flush_interval_ms"`
	ElectionTimeout   int    `json:"election_timeout_ms"`
	LoadBalancerNodes []Node `json:"load_balancer_nodes"`
}
