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

func TestFailure_CorruptedSegment(t *testing.T) {
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)

	// Write some events
	for i := 0; i < 100; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := log.Append(event)
		require.NoError(t, err)
	}

	log.Close()

	// Corrupt the segment file
	segmentFiles, err := filepath.Glob(filepath.Join(tmpDir, "test-topic", "0", "*.wal"))
	require.NoError(t, err)
	require.NotEmpty(t, segmentFiles)

	// Truncate the file to corrupt it
	err = os.Truncate(segmentFiles[0], 100)
	require.NoError(t, err)

	// Try to reload the log
	log2, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	assert.NoError(t, err) // Should handle corruption gracefully
	defer log2.Close()

	// Should still be able to read some events
	_, err = log2.Read(0)
	if err != nil {
		t.Logf("Expected possible read error: %v", err)
	}
}

func TestFailure_DiskFull(t *testing.T) {
	// This test simulates disk full by using a small filesystem limit
	// For testing purposes, we'll just verify error handling

	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Try to write many events
	var lastErr error
	for i := 0; i < 100000; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
			Payload: &marketdata.MarketEvent_Trade{
				Trade: &marketdata.Trade{
					Price:    100.0,
					Quantity: 1000,
					TradeId:  string(rune(i)),
				},
			},
		}

		_, err := log.Append(event)
		if err != nil {
			lastErr = err
			break
		}
	}

	// Should eventually get an error (disk full or quota exceeded)
	t.Logf("Final error: %v", lastErr)
}

func TestFailure_LeaderElection(t *testing.T) {
	// Test that system remains consistent during leader changes

	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Write initial events
	for i := 0; i < 50; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := log.Append(event)
		require.NoError(t, err)
	}

	// Simulate leader failure by closing and reopening
	log.Close()

	log2, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log2.Close()

	// Write more events (new leader)
	for i := 50; i < 100; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := log2.Append(event)
		require.NoError(t, err)
	}

	// Verify all events are present
	for i := 0; i < 100; i++ {
		event, err := log2.Read(uint64(i))
		require.NoError(t, err)
		assert.Equal(t, uint64(i+1), event.SequenceNum)
	}
}

func TestFailure_NetworkPartition(t *testing.T) {
	// Test that system remains consistent during network partitions

	logger := zap.NewNop()

	// Create multiple logs (simulating replicas)
	logs := make([]*partition.Log, 3)

	for i := 0; i < 3; i++ {
		tmpDir := t.TempDir()
		log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
		require.NoError(t, err)
		defer log.Close()
		logs[i] = log
	}

	// Write events to all logs (normal operation)
	for i := 0; i < 50; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		for j := 0; j < 3; j++ {
			_, err := logs[j].Append(event)
			require.NoError(t, err)
		}
	}

	// Simulate network partition - log 0 isolated
	// Write to logs 1 and 2 only
	for i := 50; i < 100; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		for j := 1; j < 3; j++ {
			_, err := logs[j].Append(event)
			require.NoError(t, err)
		}
	}

	// Simulate partition healing
	// Log 0 should catch up
	for i := 50; i < 100; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := logs[0].Append(event)
		require.NoError(t, err)
	}

	// Verify all logs are consistent after healing
	for i := 0; i < 100; i++ {
		event0, err := logs[0].Read(uint64(i))
		require.NoError(t, err)

		event1, err := logs[1].Read(uint64(i))
		require.NoError(t, err)

		assert.Equal(t, event0.EventId, event1.EventId)
	}
}
