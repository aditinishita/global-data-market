package tests

import (
	"testing"
	"testing/quick"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestProperty_OffsetMonotonicity(t *testing.T) {
	logger := zap.NewNop()

	f := func(eventIDs []string) bool {
		if len(eventIDs) == 0 {
			return true
		}

		tmpDir := t.TempDir()
		log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
		require.NoError(t, err)
		defer log.Close()

		var lastOffset uint64

		for i, eventID := range eventIDs {
			event := marketdata.MarketEvent{EventId: eventID, Symbol: "AAPL", ExchangeId: "NASDAQ", SequenceNum: uint64(i + 1)}

			offset, err := log.Append(&event)
			if err != nil {
				return false
			}

			if i > 0 && offset != lastOffset+1 {
				return false
			}
			lastOffset = offset
		}

		return true
	}

	if err := quick.Check(f, nil); err != nil {
		t.Error(err)
	}
}

func TestProperty_ReadAfterWrite(t *testing.T) {
	logger := zap.NewNop()

	f := func(eventID string) bool {
		tmpDir := t.TempDir()
		log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
		require.NoError(t, err)
		defer log.Close()

		event := marketdata.MarketEvent{EventId: eventID, Symbol: "AAPL", ExchangeId: "NASDAQ", SequenceNum: 1}

		offset, err := log.Append(&event)
		if err != nil {
			return false
		}

		readEvent, err := log.Read(offset)
		if err != nil {
			return false
		}

		return readEvent.EventId == eventID
	}

	if err := quick.Check(f, nil); err != nil {
		t.Error(err)
	}
}

func TestProperty_PartitionConsistency(t *testing.T) {
	f := func(symbol string) bool {
		if symbol == "" {
			return true
		}

		// Get partition multiple times
		part1 := getPartitionForSymbol(symbol)
		part2 := getPartitionForSymbol(symbol)
		part3 := getPartitionForSymbol(symbol)

		return part1 == part2 && part2 == part3
	}

	if err := quick.Check(f, nil); err != nil {
		t.Error(err)
	}
}
