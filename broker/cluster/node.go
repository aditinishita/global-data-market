package cluster

import (
    //"fmt"
    "sync"
    "time"
    
    "go.uber.org/zap"
)

type Node struct {
    id              int
    port            int
    partitionManager interface{} // Would be *partition.Manager in real code
    logger          *zap.SugaredLogger
    mu              sync.RWMutex
    peers           map[int]*PeerInfo
    isLeader        bool
}

type PeerInfo struct {
    ID      int
    Address string
    Port    int
    IsAlive bool
    LastSeen time.Time
}

func NewNode(id int, port int, partitionManager interface{}, logger *zap.SugaredLogger) *Node {
    return &Node{
        id:              id,
        port:            port,
        partitionManager: partitionManager,
        logger:           logger,
        peers:            make(map[int]*PeerInfo),
    }
}

func (n *Node) GetID() int {
    return n.id
}

func (n *Node) Join(joinAddr string) error {
    n.logger.Infof("Joining cluster via %s", joinAddr)
    
    // In production, this would use Raft or similar consensus
    // For this implementation, we'll simulate joining
    
    n.mu.Lock()
    defer n.mu.Unlock()
    
    // Add some default peers
    n.peers[1] = &PeerInfo{
        ID:      1,
        Address: "localhost",
        Port:    9090,
        IsAlive: true,
        LastSeen: time.Now(),
    }
    n.peers[2] = &PeerInfo{
        ID:      2,
        Address: "localhost",
        Port:    9091,
        IsAlive: true,
        LastSeen: time.Now(),
    }
    n.peers[3] = &PeerInfo{
        ID:      3,
        Address: "localhost",
        Port:    9092,
        IsAlive: true,
        LastSeen: time.Now(),
    }
    
    return nil
}

func (n *Node) Bootstrap() error {
    n.logger.Info("Bootstrapping cluster")
    
    n.mu.Lock()
    defer n.mu.Unlock()
    
    n.isLeader = true
    
    // Add self as only peer initially
    n.peers[n.id] = &PeerInfo{
        ID:      n.id,
        Address: "localhost",
        Port:    n.port,
        IsAlive: true,
        LastSeen: time.Now(),
    }
    
    return nil
}

func (n *Node) Leave() error {
    n.logger.Info("Leaving cluster")
    return nil
}

func (n *Node) GetPeers() []int {
    n.mu.RLock()
    defer n.mu.RUnlock()
    
    peers := make([]int, 0, len(n.peers))
    for id := range n.peers {
        if id != n.id {
            peers = append(peers, id)
        }
    }
    return peers
}

func (n *Node) IsLeader() bool {
    n.mu.RLock()
    defer n.mu.RUnlock()
    return n.isLeader
}