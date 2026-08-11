package partition

import (
    "fmt"
    "os"
    "path/filepath"
    "sync"
    
    "market-data-platform/proto"
    "go.uber.org/zap"
)

type Manager struct {
    partitions map[string]*Partition
    mu         sync.RWMutex
    dataDir    string
    logger     *zap.SugaredLogger
}

type Partition struct {
    Topic       string
    ID          uint32
    Log         *Log
    Leader      int
    Replicas    []int
    ISR         []int
    HighWatermark uint64
    mu          sync.RWMutex
}

func NewManager(dataDir string, logger *zap.SugaredLogger) (*Manager, error) {
    return &Manager{
        partitions: make(map[string]*Partition),
        dataDir:    dataDir,
        logger:     logger,
    }, nil
}

// LoadPartitionsFromDisk scans the data directory and loads existing partitions
func (m *Manager) LoadPartitionsFromDisk() error {
    m.logger.Info("🔄 Loading partitions from disk...")
    
    // Check if data directory exists
    if _, err := os.Stat(m.dataDir); os.IsNotExist(err) {
        m.logger.Info("📁 No existing data directory, starting fresh")
        return nil
    }
    
    topicDir := m.dataDir
    topicEntries, err := os.ReadDir(topicDir)
    if err != nil {
        return fmt.Errorf("failed to read data directory: %w", err)
    }

    loadedCount := 0
    for _, topicEntry := range topicEntries {
        if !topicEntry.IsDir() {
            continue
        }
        topic := topicEntry.Name()
        partDir := filepath.Join(topicDir, topic)
        
        partEntries, err := os.ReadDir(partDir)
        if err != nil {
            m.logger.Warnw("⚠️ Failed to read partition directory", 
                "topic", topic, "error", err)
            continue
        }

        for _, partEntry := range partEntries {
            if !partEntry.IsDir() {
                continue
            }
            
            var partID uint32
            n, err := fmt.Sscanf(partEntry.Name(), "%d", &partID)
            if err != nil || n != 1 {
                m.logger.Warnw("⚠️ Invalid partition directory name", 
                    "name", partEntry.Name())
                continue
            }

            key := partitionKey(topic, partID)
            
            // Check if already loaded (shouldn't be, but just in case)
            m.mu.RLock()
            _, exists := m.partitions[key]
            m.mu.RUnlock()
            if exists {
                continue
            }

            // Create log for this partition
            log, err := NewLog(topic, partID, m.dataDir, m.logger)
            if err != nil {
                m.logger.Warnw("⚠️ Failed to reload partition from disk", 
                    "topic", topic, 
                    "partition", partID, 
                    "error", err)
                continue
            }

            partition := &Partition{
                Topic:         topic,
                ID:            partID,
                Log:           log,
                Leader:        1, // default to node 1
                Replicas:      []int{1, 2, 3},
                ISR:           []int{1, 2, 3},
                HighWatermark: log.GetEndOffset(),
            }

            m.mu.Lock()
            m.partitions[key] = partition
            m.mu.Unlock()
            
            m.logger.Infow("✅ Reloaded partition from disk", 
                "topic", topic, 
                "partition", partID,
                "offset", log.GetEndOffset())
            loadedCount++
        }
    }
    
    m.logger.Infow("📊 Partition loading complete", "loaded", loadedCount)
    return nil
}

func (m *Manager) CreatePartition(topic string, partitionID uint32, replicas []int) error {
    m.mu.Lock()
    defer m.mu.Unlock()
    
    key := partitionKey(topic, partitionID)
    if _, exists := m.partitions[key]; exists {
        return fmt.Errorf("partition %s already exists", key)
    }
    
    log, err := NewLog(topic, partitionID, m.dataDir, m.logger)
    if err != nil {
        return err
    }
    
    partition := &Partition{
        Topic:       topic,
        ID:          partitionID,
        Log:         log,
        Leader:      replicas[0],
        Replicas:    replicas,
        ISR:         append([]int{}, replicas...),
        HighWatermark: log.GetEndOffset(),
    }
    
    m.partitions[key] = partition
    m.logger.Infof("Created partition %s with replicas %v", key, replicas)
    
    return nil
}

func (m *Manager) GetPartition(topic string, partitionID uint32) (*Partition, error) {
    m.mu.RLock()
    defer m.mu.RUnlock()
    
    key := partitionKey(topic, partitionID)
    partition, exists := m.partitions[key]
    if !exists {
        return nil, fmt.Errorf("partition %s not found", key)
    }
    
    return partition, nil
}

func (m *Manager) GetOrCreatePartition(topic string, partitionID uint32) (*Partition, error) {
    m.mu.Lock()
    defer m.mu.Unlock()
    
    key := partitionKey(topic, partitionID)
    if partition, exists := m.partitions[key]; exists {
        return partition, nil
    }
    
    // Auto-create with default replication
    replicas := []int{1, 2, 3} // Simple fixed replication
    log, err := NewLog(topic, partitionID, m.dataDir, m.logger)
    if err != nil {
        return nil, err
    }
    
    partition := &Partition{
        Topic:       topic,
        ID:          partitionID,
        Log:         log,
        Leader:      replicas[0],
        Replicas:    replicas,
        ISR:         append([]int{}, replicas...),
        HighWatermark: log.GetEndOffset(),
    }
    
    m.partitions[key] = partition
    m.logger.Infof("Auto-created partition %s with replicas %v", key, replicas)
    
    return partition, nil
}

func (m *Manager) Append(topic string, partitionID uint32, event *marketdata.MarketEvent) (uint64, error) {
    partition, err := m.GetOrCreatePartition(topic, partitionID)
    if err != nil {
        return 0, err
    }
    
    return partition.Log.Append(event)
}

func (m *Manager) Read(topic string, partitionID uint32, offset uint64) (*marketdata.MarketEvent, error) {
    partition, err := m.GetPartition(topic, partitionID)
    if err != nil {
        return nil, err
    }
    
    return partition.Log.Read(offset)
}

func (m *Manager) ReadRange(topic string, partitionID uint32, startOffset, endOffset uint64) ([]*marketdata.MarketEvent, error) {
    partition, err := m.GetPartition(topic, partitionID)
    if err != nil {
        return nil, err
    }
    
    return partition.Log.ReadRange(startOffset, endOffset)
}

func (m *Manager) UpdateHighWatermark(topic string, partitionID uint32, watermark uint64) error {
    partition, err := m.GetPartition(topic, partitionID)
    if err != nil {
        return err
    }
    
    partition.mu.Lock()
    defer partition.mu.Unlock()
    
    if watermark > partition.HighWatermark {
        partition.HighWatermark = watermark
    }
    
    return nil
}

func (m *Manager) GetHighWatermark(topic string, partitionID uint32) (uint64, error) {
    partition, err := m.GetPartition(topic, partitionID)
    if err != nil {
        return 0, err
    }
    
    partition.mu.RLock()
    defer partition.mu.RUnlock()
    
    return partition.HighWatermark, nil
}

func (m *Manager) GetAllPartitions() []*Partition {
    m.mu.RLock()
    defer m.mu.RUnlock()
    
    partitions := make([]*Partition, 0, len(m.partitions))
    for _, p := range m.partitions {
        partitions = append(partitions, p)
    }
    
    return partitions
}

func (m *Manager) Close() error {
    m.mu.Lock()
    defer m.mu.Unlock()
    
    for _, partition := range m.partitions {
        if err := partition.Log.Close(); err != nil {
            m.logger.Errorf("Failed to close partition log: %v", err)
        }
    }
    
    return nil
}

func partitionKey(topic string, partitionID uint32) string {
    return fmt.Sprintf("%s-%d", topic, partitionID)
}