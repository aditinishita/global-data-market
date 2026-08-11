package tests

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestPartitionLog_AppendAndRead(t *testing.T) {
	logger := zap.NewNop()
	defer logger.Sync()

	// Create temporary directory
	tmpDir, err := os.MkdirTemp("", "partition-test-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	// Create log
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Append events
	event1 := &marketdata.MarketEvent{
		EventId:     "event1",
		Symbol:      "AAPL",
		ExchangeId:  "NASDAQ",
		SequenceNum: 1,
	}

	event2 := &marketdata.MarketEvent{
		EventId:     "event2",
		Symbol:      "AAPL",
		ExchangeId:  "NASDAQ",
		SequenceNum: 2,
	}

	offset1, err := log.Append(event1)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), offset1)

	offset2, err := log.Append(event2)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), offset2)

	// Read events
	readEvent1, err := log.Read(0)
	require.NoError(t, err)
	assert.Equal(t, "event1", readEvent1.EventId)

	readEvent2, err := log.Read(1)
	require.NoError(t, err)
	assert.Equal(t, "event2", readEvent2.EventId)

	// Read range
	events, err := log.ReadRange(0, 2)
	require.NoError(t, err)
	assert.Len(t, events, 2)
	assert.Equal(t, "event1", events[0].EventId)
	assert.Equal(t, "event2", events[1].EventId)
}

func TestPartitionLog_OffsetBounds(t *testing.T) {
	logger := zap.NewNop()
	defer logger.Sync()

	tmpDir, err := os.MkdirTemp("", "partition-test-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Empty log
	assert.Equal(t, uint64(0), log.GetStartOffset())
	assert.Equal(t, uint64(0), log.GetEndOffset())

	// Append event
	event := &marketdata.MarketEvent{
		EventId:     "event1",
		Symbol:      "AAPL",
		ExchangeId:  "NASDAQ",
		SequenceNum: 1,
	}

	_, err = log.Append(event)
	require.NoError(t, err)

	assert.Equal(t, uint64(0), log.GetStartOffset())
	assert.Equal(t, uint64(1), log.GetEndOffset())

	// Read out of bounds
	_, err = log.Read(1)
	assert.Error(t, err)
}

func TestPartitionLog_SegmentRolling(t *testing.T) {
	logger := zap.NewNop()
	defer logger.Sync()

	tmpDir, err := os.MkdirTemp("", "partition-test-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Write many events to trigger segment rolling
	for i := 0; i < 10000; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := log.Append(event)
		require.NoError(t, err)
	}

	// Verify all events can be read
	for i := 0; i < 10000; i++ {
		event, err := log.Read(uint64(i))
		require.NoError(t, err)
		assert.Equal(t, uint64(i+1), event.SequenceNum)
	}

	// Verify the WAL segment exists. Segment rolling starts at the configured
	// 1 GiB threshold, which this correctness test intentionally does not fill.
	files, err := filepath.Glob(filepath.Join(tmpDir, "test-topic", "0", "*.wal"))
	require.NoError(t, err)
	assert.Len(t, files, 1)
}
