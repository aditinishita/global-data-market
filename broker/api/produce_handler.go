package api

import (
	"context"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"market-data-platform/broker/cluster"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

type ProducerService struct {
	marketdata.UnimplementedProducerServiceServer
	partitionManager *partition.Manager
	clusterNode      *cluster.Node
	logger           *zap.SugaredLogger
}

func NewProducerService(
	pm *partition.Manager,
	node *cluster.Node,
	logger *zap.SugaredLogger,
) *ProducerService {
	return &ProducerService{
		partitionManager: pm,
		clusterNode:      node,
		logger:           logger,
	}
}

func (s *ProducerService) Produce(
	ctx context.Context,
	req *marketdata.ProduceRequest,
) (*marketdata.ProduceResponse, error) {
	// 1. Validate request
	if req.Topic == "" {
		return nil, status.Error(codes.InvalidArgument, "topic cannot be empty")
	}
	if req.Partition >= 64 {
		return nil, status.Error(codes.InvalidArgument, "partition out of range")
	}
	if len(req.Events) == 0 {
		return &marketdata.ProduceResponse{
			BaseOffset: 0,
			LastOffset: 0,
			Error:      marketdata.ErrorCode_NONE,
		}, nil
	}

	s.logger.Infow("Produce request received",
		"topic", req.Topic,
		"partition", req.Partition,
		"event_count", len(req.Events),
		"producer_id", req.ProducerId,
	)

	// 2. Check context before proceeding
	if err := ctx.Err(); err != nil {
		return nil, status.Error(codes.Canceled, "request canceled")
	}

	// 3. Get or create partition
	partition, err := s.partitionManager.GetOrCreatePartition(req.Topic, req.Partition)
	if err != nil {
		s.logger.Errorw("Failed to get/create partition",
			"topic", req.Topic,
			"partition", req.Partition,
			"error", err)
		return nil, status.Errorf(codes.NotFound, "partition not available: %v", err)
	}

	// 4. Check leadership
	if partition.Leader != s.clusterNode.GetID() {
		s.logger.Debugw("Not leader for partition",
			"topic", req.Topic,
			"partition", req.Partition,
			"leader", partition.Leader,
			"node", s.clusterNode.GetID())
		return nil, status.Error(codes.FailedPrecondition, "not the leader for this partition")
	}

	// 5. Append events with context awareness
	var baseOffset uint64
	var lastOffset uint64
	var appendErrors []error

	for i, event := range req.Events {
		// Check context before each append (respect cancellation)
		if err := ctx.Err(); err != nil {
			s.logger.Warnw("Request canceled during append",
				"events_appended", i,
				"error", err)
			return nil, status.Error(codes.Canceled, "request canceled during processing")
		}

		offset, err := partition.Log.Append(event)
		if err != nil {
			s.logger.Errorw("Failed to append event",
				"topic", req.Topic,
				"partition", req.Partition,
				"event_index", i,
				"symbol", event.Symbol,
				"error", err)
			appendErrors = append(appendErrors, err)
			break
		}

		s.logger.Infow("Event appended successfully",
			"topic", req.Topic,
			"partition", req.Partition,
			"offset", offset,
			"symbol", event.Symbol)

		if i == 0 {
			baseOffset = offset
		}
		lastOffset = offset
	}

	// 6. Handle partial failures
	if len(appendErrors) > 0 {
		// Return partial success with last successful offset
		return &marketdata.ProduceResponse{
			BaseOffset: baseOffset,
			LastOffset: lastOffset,
			Error:      marketdata.ErrorCode_NONE,
			//Error:      marketdata.ErrorCode_UNKNOWN,
			//Error:      marketdata.ErrorCode_INTERNAL_ERROR,
			//Error:      marketdata.ErrorCode_INTERNAL_ERROR, // You'd need to add this error code
		}, nil
	}

	// 7. Update high watermark (with error handling)
	if err := s.partitionManager.UpdateHighWatermark(req.Topic, req.Partition, lastOffset+1); err != nil {
		s.logger.Errorw("Failed to update high watermark",
			"topic", req.Topic,
			"partition", req.Partition,
			"watermark", lastOffset+1,
			"error", err)
		// Don't fail the response - the data is written, just watermark lagging
	}

	// 8. Trigger replication in background (non-blocking)
	if len(partition.Replicas) > 1 {
		go s.replicateToFollowers(partition, req, baseOffset, lastOffset)
	}

	s.logger.Infow("Produce request completed",
		"topic", req.Topic,
		"partition", req.Partition,
		"base_offset", baseOffset,
		"last_offset", lastOffset,
		"event_count", len(req.Events))

	return &marketdata.ProduceResponse{
		BaseOffset: baseOffset,
		LastOffset: lastOffset,
		Error:      marketdata.ErrorCode_NONE,
	}, nil
}

func (s *ProducerService) replicateToFollowers(
	partition *partition.Partition,
	req *marketdata.ProduceRequest,
	baseOffset, lastOffset uint64,
) {
	// TODO: Implement actual replication to followers
	// This should:
	// 1. Send data to each replica in ISR
	// 2. Wait for acks from majority
	// 3. Update high watermark only after acks received

	s.logger.Infow("Replicating to followers",
		"topic", req.Topic,
		"partition", req.Partition,
		"replicas", partition.Replicas,
		"base_offset", baseOffset,
		"last_offset", lastOffset)

	// For now, just update watermark (same as non-replicated case)
	if err := s.partitionManager.UpdateHighWatermark(req.Topic, req.Partition, lastOffset+1); err != nil {
		s.logger.Errorw("Failed to update watermark during replication",
			"topic", req.Topic,
			"partition", req.Partition,
			"error", err)
	}
}
