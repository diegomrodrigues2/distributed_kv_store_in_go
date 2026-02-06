package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/api"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/cluster"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/storage"
)

func main() {
	nodeID := flag.String("id", "node1", "Node ID")
	configPath := flag.String("config", "config.json", "Path to config file")
	flag.Parse()

	content, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("Failed to read config: %v", err)
	}

	var config models.Config
	if err := json.Unmarshal(content, &config); err != nil {
		log.Fatalf("Failed to parse config: %v", err)
	}

	// Update current node ID in config
	config.CurrentNodeID = *nodeID

	// Find our address
	var address string
	for _, n := range config.Nodes {
		if n.ID == *nodeID {
			address = n.Address
			break
		}
	}

	if address == "" {
		log.Fatalf("Node ID %s not found in config", *nodeID)
	}

	// Init Storage
	store, err := storage.NewStorageService(*nodeID, config.StoragePath)
	if err != nil {
		log.Fatalf("Failed to init storage: %v", err)
	}

	// Periodic Flush
	go func() {
		for {
			time.Sleep(time.Duration(config.FlushInterval) * time.Millisecond)
			if err := store.Flush(); err != nil {
				log.Printf("Error flushing memtable: %v", err)
			}
		}
	}()

	// Init Cluster
	clus := cluster.NewClusterService(*nodeID, &config, store)
	clus.Start()

	// Init API
	server := api.NewServer(*nodeID, store, clus)
	if err := server.Start(address); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
