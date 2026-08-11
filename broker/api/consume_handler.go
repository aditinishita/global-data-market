package api

import (
    "context"
    "time"
    
    "market-data-platform/broker/partition"
    "market-data-platform/broker/cluster"
    "market-data-platform/proto"
    "go.uber.org/zap"
)

type ConsumerService struct {
    marketdata.UnimplementedConsumerServiceServer
    partitionManager *partition.Manager
    clusterNode      *cluster.Node
    logger          *zap.SugaredLogger
}

func NewConsumerService(
    pm *partition.Manager,
    node *cluster.Node,
    logger *zap.SugaredLogger,
) *ConsumerService {
    return &ConsumerService{
        partitionManager: pm,
        clusterNode:      node,
        logger:           logger,
    }
}

func (s *ConsumerService) Fetch(
    ctx context.Context,
    req *marketdata.FetchRequest,
) (*marketdata.FetchResponse, error) {
    s.logger.Infow("📥 Fetch request received",
        "topic", req.Topic,
        "partition", req.Partition,
        "start_offset", req.StartOffset,
        "max_bytes", req.MaxBytes,
        "max_wait_ms", req.MaxWaitMs)
    
    // Get partition (using GetOrCreatePartition to ensure it exists)
    partition, err := s.partitionManager.GetOrCreatePartition(req.Topic, req.Partition)
    if err != nil {
        s.logger.Errorw("❌ Failed to get partition", 
            "topic", req.Topic, 
            "partition", req.Partition, 
            "error", err)
        return &marketdata.FetchResponse{
            Error: marketdata.ErrorCode_PARTITION_NOT_FOUND,
        }, nil
    }
    
    // Check if this node is the leader (consumers should read from leader)
    if partition.Leader != s.clusterNode.GetID() {
        s.logger.Debugw("Not leader for partition", 
            "topic", req.Topic, 
            "partition", req.Partition,
            "leader", partition.Leader,
            "node", s.clusterNode.GetID())
        return &marketdata.FetchResponse{
            Error: marketdata.ErrorCode_LEADER_NOT_AVAILABLE,
        }, nil
    }
    
    // Get current end offset
    endOffset := partition.Log.GetEndOffset()
    s.logger.Infow("📊 Partition status",
        "topic", req.Topic,
        "partition", req.Partition,
        "end_offset", endOffset,
        "requested_offset", req.StartOffset)
    
    // If requested offset is beyond end, wait for data if requested
    if req.StartOffset >= endOffset {
        if req.MaxWaitMs > 0 {
            s.logger.Infow("⏳ Waiting for new data", 
                "wait_ms", req.MaxWaitMs,
                "current_offset", endOffset)
            
            deadline := time.Now().Add(time.Duration(req.MaxWaitMs) * time.Millisecond)
            for time.Now().Before(deadline) {
                // Check context cancellation
                if err := ctx.Err(); err != nil {
                    s.logger.Warnw("Context cancelled while waiting", "error", err)
                    return nil, err
                }
                
                time.Sleep(10 * time.Millisecond)
                endOffset = partition.Log.GetEndOffset()
                if endOffset > req.StartOffset {
                    s.logger.Infow("✅ New data arrived", 
                        "new_offset", endOffset)
                    break
                }
            }
        }
        
        // If still no data, return empty response
        if req.StartOffset >= endOffset {
            // Get high watermark
            highWatermark, err := s.partitionManager.GetHighWatermark(req.Topic, req.Partition)
            if err != nil {
                s.logger.Errorw("❌ Failed to get high watermark", "error", err)
                // Continue without watermark
            }
            
            s.logger.Infow("📭 No new data available",
                "end_offset", endOffset,
                "high_watermark", highWatermark)
            
            return &marketdata.FetchResponse{
                Events:         []*marketdata.MarketEvent{},
                HighWatermark:  highWatermark,
                LastOffset:     endOffset,
                Error:          marketdata.ErrorCode_NONE,
            }, nil
        }
    }
    
    // FIX: Calculate max offset correctly, ensuring at least one event if data exists
    const avgEventSize = 100 // approximate bytes per event
    maxOffset := endOffset    // default to reading all available

    if req.MaxBytes > 0 {
        // Estimate max events, but ensure at least one if there is data
        maxEvents := int(req.MaxBytes / avgEventSize)
        if maxEvents == 0 && req.StartOffset < endOffset {
            maxEvents = 1 // at least one event
        }
        limit := req.StartOffset + uint64(maxEvents)
        if limit < maxOffset {
            maxOffset = limit
        }
    }
    
    s.logger.Infow("📖 Reading events",
        "start", req.StartOffset,
        "end", maxOffset,
        "max_bytes", req.MaxBytes)
    
    // Read events
    events, err := partition.Log.ReadRange(req.StartOffset, maxOffset)
    if err != nil {
        s.logger.Errorw("❌ Failed to read events", 
            "start", req.StartOffset,
            "end", maxOffset,
            "error", err)
        return &marketdata.FetchResponse{
            Error: marketdata.ErrorCode_OFFSET_OUT_OF_RANGE,
        }, nil
    }
    
    // Get high watermark for response
    highWatermark, err := s.partitionManager.GetHighWatermark(req.Topic, req.Partition)
    if err != nil {
        s.logger.Errorw("❌ Failed to get high watermark", "error", err)
        // Continue without watermark
    }
    
    s.logger.Infow("✅ Fetch completed",
        "topic", req.Topic,
        "partition", req.Partition,
        "events_returned", len(events),
        "last_offset", maxOffset,
        "high_watermark", highWatermark)
    
    return &marketdata.FetchResponse{
        Events:         events,
        HighWatermark:  highWatermark,
        LastOffset:     maxOffset,
        Error:          marketdata.ErrorCode_NONE,
    }, nil
}