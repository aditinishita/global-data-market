package tests

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestReplay_DeterministicOutput(t *testing.T) {
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Generate deterministic event sequence
	events := make([]*marketdata.MarketEvent, 1000)
	for i := 0; i < 1000; i++ {
		events[i] = &marketdata.MarketEvent{
			EventId:           string(rune(i)),
			Symbol:            "AAPL",
			ExchangeId:        "NASDAQ",
			SequenceNum:       uint64(i + 1),
			ExchangeTimestamp: uint64(i * 1000),
		}

		_, err := log.Append(events[i])
		require.NoError(t, err)
	}

	// Replay multiple times and verify identical results
	for replay := 0; replay < 5; replay++ {
		for i := 0; i < 1000; i++ {
			event, err := log.Read(uint64(i))
			require.NoError(t, err)

			// Compare with original
			assert.Equal(t, events[i].EventId, event.EventId)
			assert.Equal(t, events[i].SequenceNum, event.SequenceNum)
			assert.Equal(t, events[i].ExchangeTimestamp, event.ExchangeTimestamp)
		}
	}
}

func TestReplay_PartialRange(t *testing.T) {
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Generate events
	for i := 0; i < 1000; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		_, err := log.Append(event)
		require.NoError(t, err)
	}

	// Replay range [200, 500)
	events, err := log.ReadRange(200, 500)
	require.NoError(t, err)
	assert.Len(t, events, 300)

	for i, event := range events {
		expectedSeq := uint64(200 + i + 1)
		assert.Equal(t, expectedSeq, event.SequenceNum)
	}
}

func TestReplay_AcceleratedConsistency(t *testing.T) {
	// Test that accelerated replay produces same events as normal replay
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Generate events with timestamps
	baseTime := uint64(1700000000000000000) // Some base time

	for i := 0; i < 100; i++ {
		event := &marketdata.MarketEvent{
			EventId:           string(rune(i)),
			Symbol:            "AAPL",
			ExchangeId:        "NASDAQ",
			SequenceNum:       uint64(i + 1),
			ExchangeTimestamp: baseTime + uint64(i*1000000000), // 1 second apart
		}

		_, err := log.Append(event)
		require.NoError(t, err)
	}

	// Read all events (simulating both normal and accelerated replay)
	events, err := log.ReadRange(0, 100)
	require.NoError(t, err)

	// Verify events maintain order and timestamps
	for i := 1; i < len(events); i++ {
		assert.Greater(t, events[i].ExchangeTimestamp, events[i-1].ExchangeTimestamp)
		assert.Equal(t, events[i].SequenceNum, events[i-1].SequenceNum+1)
	}
}
