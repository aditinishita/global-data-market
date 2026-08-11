package tests

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestReplication_LogConsistency(t *testing.T) {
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

	// Write events to leader (log 0)
	events := make([]*marketdata.MarketEvent, 100)

	for i := 0; i < 100; i++ {
		events[i] = &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		offset, err := logs[0].Append(events[i])
		require.NoError(t, err)
		assert.Equal(t, uint64(i), offset)
	}

	// Simulate replication to followers
	for i := 0; i < 100; i++ {
		for j := 1; j < 3; j++ {
			offset, err := logs[j].Append(events[i])
			require.NoError(t, err)
			assert.Equal(t, uint64(i), offset)
		}
	}

	// Verify all logs are identical
	for i := 0; i < 100; i++ {
		for j := 0; j < 3; j++ {
			event, err := logs[j].Read(uint64(i))
			require.NoError(t, err)
			assert.Equal(t, events[i].EventId, event.EventId)
			assert.Equal(t, events[i].SequenceNum, event.SequenceNum)
		}
	}
}

func TestReplication_LeaderFailure(t *testing.T) {
	logger := zap.NewNop()

	// Create logs
	logs := make([]*partition.Log, 3)

	for i := 0; i < 3; i++ {
		tmpDir := t.TempDir()
		log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
		require.NoError(t, err)
		defer log.Close()
		logs[i] = log
	}

	// Write initial events to all logs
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

	// Simulate leader failure - stop writing to log 0
	// Continue writing to logs 1 and 2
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

	// Verify logs 1 and 2 are consistent
	for i := 50; i < 100; i++ {
		event1, err := logs[1].Read(uint64(i))
		require.NoError(t, err)

		event2, err := logs[2].Read(uint64(i))
		require.NoError(t, err)

		assert.Equal(t, event1.EventId, event2.EventId)
		assert.Equal(t, event1.SequenceNum, event2.SequenceNum)
	}

	// Log 0 should have fewer events
	_, err := logs[0].Read(99)
	assert.Error(t, err)
}
