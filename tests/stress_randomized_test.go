package tests

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"market-data-platform/broker/partition"
	"market-data-platform/proto"
)

func TestStress_RandomOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	rand.Seed(time.Now().UnixNano())

	const numOperations = 10000
	const numSymbols = 10

	symbols := []string{"AAPL", "MSFT", "GOOG", "AMZN", "META", "TSLA", "JPM", "GS", "V", "MA"}
	writtenEvents := make([]*marketdata.MarketEvent, 0, numOperations)

	// Perform random write operations
	for i := 0; i < numOperations; i++ {
		symbol := symbols[rand.Intn(len(symbols))]

		event := &marketdata.MarketEvent{
			EventId:           string(rune(i)),
			Symbol:            symbol,
			ExchangeId:        "NASDAQ",
			SequenceNum:       uint64(i + 1),
			ExchangeTimestamp: uint64(time.Now().UnixNano()),
		}

		// Random payload type
		switch rand.Intn(3) {
		case 0:
			event.Payload = &marketdata.MarketEvent_Trade{
				Trade: &marketdata.Trade{
					Price:    100.0 + rand.Float64()*50,
					Quantity: uint64(rand.Intn(10000) + 1),
					TradeId:  string(rune(i)),
				},
			}
		case 1:
			event.Payload = &marketdata.MarketEvent_Quote{
				Quote: &marketdata.QuoteUpdate{
					BidPrice: 100.0 + rand.Float64()*50,
					AskPrice: 101.0 + rand.Float64()*50,
					BidSize:  uint64(rand.Intn(10000) + 100),
					AskSize:  uint64(rand.Intn(10000) + 100),
				},
			}
		case 2:
			event.Payload = &marketdata.MarketEvent_OrderbookDelta{
				OrderbookDelta: &marketdata.OrderBookDelta{
					Level: uint32(rand.Intn(10) + 1),
					Price: 100.0 + rand.Float64()*50,
					Size:  uint64(rand.Intn(1000) + 1),
				},
			}
		}

		offset, err := log.Append(event)
		require.NoError(t, err)
		assert.Equal(t, uint64(i), offset)

		writtenEvents = append(writtenEvents, event)
	}

	// Verify all events can be read correctly
	for i := 0; i < numOperations; i++ {
		event, err := log.Read(uint64(i))
		require.NoError(t, err)

		assert.Equal(t, writtenEvents[i].EventId, event.EventId)
		assert.Equal(t, writtenEvents[i].Symbol, event.Symbol)
		assert.Equal(t, writtenEvents[i].SequenceNum, event.SequenceNum)
	}
}

func TestStress_ConcurrentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	logger := zap.NewNop()

	tmpDir := t.TempDir()
	log, err := partition.NewLog("test-topic", 0, tmpDir, logger.Sugar())
	require.NoError(t, err)
	defer log.Close()

	const numGoroutines = 10
	const numWritesPerGoroutine = 1000

	var wg sync.WaitGroup
	errors := make(chan error, numGoroutines*numWritesPerGoroutine)

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			for i := 0; i < numWritesPerGoroutine; i++ {
				event := &marketdata.MarketEvent{
					EventId:     string(rune(goroutineID*10000 + i)),
					Symbol:      "AAPL",
					ExchangeId:  "NASDAQ",
					SequenceNum: uint64(goroutineID*10000 + i + 1),
				}

				_, err := log.Append(event)
				if err != nil {
					errors <- err
				}
			}
		}(g)
	}

	wg.Wait()
	close(errors)

	// Check for errors
	for err := range errors {
		assert.NoError(t, err)
	}

	// Verify total events written
	endOffset := log.GetEndOffset()
	expectedEvents := numGoroutines * numWritesPerGoroutine
	assert.Equal(t, uint64(expectedEvents), endOffset)
}
