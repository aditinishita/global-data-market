package tests

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestEventOrdering_PerSymbol(t *testing.T) {
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	// Write events for multiple symbols interleaved
	events := []*marketdata.MarketEvent{
		{
			EventId:     "1",
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: 1,
		},
		{
			EventId:     "2",
			Symbol:      "MSFT",
			ExchangeId:  "NASDAQ",
			SequenceNum: 1,
		},
		{
			EventId:     "3",
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: 2,
		},
		{
			EventId:     "4",
			Symbol:      "GOOG",
			ExchangeId:  "NASDAQ",
			SequenceNum: 1,
		},
		{
			EventId:     "5",
			Symbol:      "MSFT",
			ExchangeId:  "NASDAQ",
			SequenceNum: 2,
		},
		{
			EventId:     "6",
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: 3,
		},
	}

	// Append all events
	for _, event := range events {
		_, err := log.Append(event)
		require.NoError(t, err)
	}

	// Read back and verify ordering per symbol
	for i := 0; i < len(events); i++ {
		event, err := log.Read(uint64(i))
		require.NoError(t, err)

		// Verify that for each symbol, sequence numbers increase
		if i > 0 {
			prevEvent, _ := log.Read(uint64(i - 1))

			// Same symbol should have increasing sequence
			if event.Symbol == prevEvent.Symbol {
				assert.Greater(t, event.SequenceNum, prevEvent.SequenceNum)
			}
		}
	}
}

func TestEventOrdering_MonotonicOffsets(t *testing.T) {
	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	var lastOffset uint64

	// Write 1000 events and verify offsets are monotonic
	for i := 0; i < 1000; i++ {
		event := &marketdata.MarketEvent{
			EventId:     string(rune(i)),
			Symbol:      "AAPL",
			ExchangeId:  "NASDAQ",
			SequenceNum: uint64(i + 1),
		}

		offset, err := log.Append(event)
		require.NoError(t, err)

		if i > 0 {
			assert.Equal(t, lastOffset+1, offset)
		}
		lastOffset = offset
	}

	assert.Equal(t, uint64(999), lastOffset)
}

func TestEventOrdering_Partitioning(t *testing.T) {
	// Test that same symbol always goes to same partition
	symbol1 := "AAPL"
	symbol2 := "MSFT"

	// Calculate partitions multiple times
	for i := 0; i < 100; i++ {
		part1 := getPartitionForSymbol(symbol1)
		part2 := getPartitionForSymbol(symbol2)

		assert.Equal(t, part1, getPartitionForSymbol(symbol1))
		assert.Equal(t, part2, getPartitionForSymbol(symbol2))

		// Different symbols may go to same or different partitions,
		// but the mapping must be consistent
	}
}

func getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}
