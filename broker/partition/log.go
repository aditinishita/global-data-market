package partition

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"market-data-platform/broker/wal"
	"market-data-platform/proto"
)

// Log represents a partition log with WAL backing
type Log struct {
	wal        *wal.WAL
	partition  uint32
	topic      string
	dataDir    string
	logger     *zap.SugaredLogger
	mu         sync.RWMutex
	lastOffset uint64
}

// NewLog creates a new partition log
func NewLog(topic string, partition uint32, dataDir string, logger *zap.SugaredLogger) (*Log, error) {
	// Create partition directory
	partDir := filepath.Join(dataDir, topic, fmt.Sprintf("%d", partition))
	if err := os.MkdirAll(partDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create partition directory: %w", err)
	}

	// Create WAL file
	walPath := filepath.Join(partDir, "00000000000000000000.wal")
	w, err := wal.NewWAL(walPath, 0, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create WAL: %w", err)
	}

	// Get the current last offset from WAL
	lastOffset := w.GetLastOffset()

	logger.Infow("✅ Created log",
		"topic", topic,
		"partition", partition,
		"path", partDir,
		"last_offset", lastOffset)

	return &Log{
		wal:        w,
		partition:  partition,
		topic:      topic,
		dataDir:    partDir,
		logger:     logger,
		lastOffset: lastOffset,
	}, nil
}

// Append adds an event to the log
func (l *Log) Append(event *marketdata.MarketEvent) (uint64, error) {
	l.logger.Infow("🔵 LOG APPEND STARTED",
		"symbol", event.Symbol,
		"seq", event.SequenceNum,
		"time", time.Now().UnixNano())

	// Set broker timestamp
	event.BrokerTimestamp = uint64(time.Now().UnixNano())

	// Marshal the event to protobuf
	l.logger.Infow("🟡 Marshaling event", "symbol", event.Symbol)
	data, err := proto.Marshal(event)
	if err != nil {
		l.logger.Errorw("🔴 Marshal failed",
			"symbol", event.Symbol,
			"error", err)
		return 0, fmt.Errorf("failed to marshal event: %w", err)
	}
	l.logger.Infow("🟢 Marshaled successfully",
		"symbol", event.Symbol,
		"bytes", len(data))

	// Append to WAL
	l.logger.Infow("🟠 Calling WAL.Append", "symbol", event.Symbol)
	offset, err := l.wal.Append(data)
	if err != nil {
		l.logger.Errorw("🔴 WAL Append failed",
			"symbol", event.Symbol,
			"error", err)
		return 0, fmt.Errorf("failed to append to WAL: %w", err)
	}
	l.logger.Infow("🟢 WAL.Append succeeded",
		"symbol", event.Symbol,
		"offset", offset)

	// Update last offset
	l.mu.Lock()
	l.lastOffset = offset + 1
	l.mu.Unlock()

	l.logger.Infow("✅ LOG APPEND COMPLETE",
		"symbol", event.Symbol,
		"offset", offset,
		"time", time.Now().UnixNano())

	return offset, nil
}

// Read reads a single event at a specific offset
func (l *Log) Read(offset uint64) (*marketdata.MarketEvent, error) {
	l.logger.Debugw("📖 Reading single event", "offset", offset)

	// Use WAL to read the entry
	entry, err := l.wal.Read(offset)
	if err != nil {
		l.logger.Errorw("❌ WAL read failed",
			"offset", offset,
			"error", err)
		return nil, fmt.Errorf("failed to read from WAL: %w", err)
	}

	// Unmarshal the event
	event := &marketdata.MarketEvent{}
	if err := proto.Unmarshal(entry.Data, event); err != nil {
		l.logger.Errorw("❌ Unmarshal failed",
			"offset", offset,
			"error", err)
		return nil, fmt.Errorf("failed to unmarshal event: %w", err)
	}

	l.logger.Debugw("✅ Read successful",
		"offset", offset,
		"symbol", event.Symbol)

	return event, nil
}

// ReadRange reads events in the half-open range [startOffset, endOffset).
func (l *Log) ReadRange(startOffset, endOffset uint64) ([]*marketdata.MarketEvent, error) {
	l.logger.Infow("📖 Reading range",
		"start", startOffset,
		"end", endOffset)

	if startOffset > endOffset {
		return []*marketdata.MarketEvent{}, fmt.Errorf("start offset %d > end offset %d", startOffset, endOffset)
	}

	// Get raw entries from WAL
	rawEntries, err := l.wal.ReadRange(startOffset, endOffset)
	if err != nil {
		l.logger.Errorw("❌ WAL read failed",
			"start", startOffset,
			"end", endOffset,
			"error", err)
		return nil, fmt.Errorf("WAL read failed: %w", err)
	}

	// Unmarshal each entry
	events := make([]*marketdata.MarketEvent, 0, len(rawEntries))
	for i, data := range rawEntries {
		event := &marketdata.MarketEvent{}
		if err := proto.Unmarshal(data, event); err != nil {
			l.logger.Warnw("⚠️ Failed to unmarshal event, skipping",
				"index", i,
				"error", err)
			continue
		}
		events = append(events, event) // FIXED: was appending events to itself
	}

	l.logger.Infow("✅ Read range complete",
		"requested_start", startOffset,
		"requested_end", endOffset,
		"actual_events", len(events))

	return events, nil
}

// GetEndOffset returns the last written offset
func (l *Log) GetEndOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastOffset
}

// GetStartOffset returns the first available offset
func (l *Log) GetStartOffset() uint64 {
	// For now, assume 0. In production, you'd read from the first entry in WAL
	return 0
}

// Close closes the log and its WAL
func (l *Log) Close() error {
	l.logger.Infow("Closing log",
		"topic", l.topic,
		"partition", l.partition)

	if err := l.wal.Close(); err != nil {
		l.logger.Errorw("❌ Failed to close WAL",
			"error", err)
		return err
	}

	return nil
}

// Flush ensures all data is written to disk
func (l *Log) Flush() error {
	l.logger.Debugw("Flushing log",
		"topic", l.topic,
		"partition", l.partition)

	if err := l.wal.Sync(); err != nil {
		l.logger.Errorw("❌ Failed to sync WAL",
			"error", err)
		return err
	}

	return nil
}

// Delete removes the log files from disk (use with caution)
func (l *Log) Delete() error {
	l.logger.Warnw("🗑️ Deleting log",
		"topic", l.topic,
		"partition", l.partition)

	// Close first
	if err := l.Close(); err != nil {
		return err
	}

	// Remove directory
	if err := os.RemoveAll(l.dataDir); err != nil {
		l.logger.Errorw("❌ Failed to delete log directory",
			"path", l.dataDir,
			"error", err)
		return err
	}

	return nil
}
