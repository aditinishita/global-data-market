package main

import (
	"context"
	"flag"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
	"market-data-platform/proto"
	"strings"
	"time"
)

type ReplayClient struct {
	brokers     []string
	topic       string
	symbol      string
	startOffset uint64
	endOffset   uint64
	accelerate  bool
}

func NewReplayClient(brokers []string, topic, symbol string, startOffset, endOffset uint64, accelerate bool) *ReplayClient {
	return &ReplayClient{
		brokers:     brokers,
		topic:       topic,
		symbol:      symbol,
		startOffset: startOffset,
		endOffset:   endOffset,
		accelerate:  accelerate,
	}
}

func (r *ReplayClient) Replay() error {
	log.Printf("Starting replay for symbol %s", r.symbol)
	log.Printf("Offset range: %d - %d", r.startOffset, r.endOffset)
	log.Printf("Accelerated mode: %v", r.accelerate)

	partition := r.getPartitionForSymbol(r.symbol)

	// Connect to broker
	conn, err := grpc.Dial(r.brokers[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to broker: %v", err)
	}
	defer conn.Close()

	client := marketdata.NewConsumerServiceClient(conn)

	offset := r.startOffset
	eventsProcessed := 0
	startTime := time.Now()
	lastLogTime := startTime

	for offset < r.endOffset {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.Fetch(ctx, &marketdata.FetchRequest{
			ConsumerGroup: "replay-client",
			Topic:         r.topic,
			Partition:     partition,
			StartOffset:   offset,
			MaxBytes:      10 * 1024 * 1024,
			MaxWaitMs:     1000,
		})
		cancel()

		if err != nil {
			return fmt.Errorf("fetch error: %v", err)
		}

		if resp.Error != marketdata.ErrorCode_NONE {
			return fmt.Errorf("broker error: %v", resp.Error)
		}

		if len(resp.Events) == 0 {
			break
		}

		// Process events
		for _, event := range resp.Events {
			// Verify symbol matches
			if event.Symbol != r.symbol {
				log.Printf("Warning: Expected symbol %s, got %s", r.symbol, event.Symbol)
			}

			eventsProcessed++

			// Log progress
			if time.Since(lastLogTime) > time.Second {
				elapsed := time.Since(startTime)
				rate := float64(eventsProcessed) / elapsed.Seconds()
				log.Printf("Replay progress: %d/%d events (%.2f events/sec)",
					eventsProcessed, r.endOffset-r.startOffset, rate)
				lastLogTime = time.Now()
			}

			// Simulate processing delay unless accelerated
			if !r.accelerate {
				time.Sleep(10 * time.Microsecond) // 100,000 events/sec max
			}
		}
		offset = resp.LastOffset
	}

	elapsed := time.Since(startTime)
	log.Printf("Replay completed: %d events processed in %v", eventsProcessed, elapsed)
	log.Printf("Average rate: %.2f events/sec", float64(eventsProcessed)/elapsed.Seconds())

	return nil
}

func (r *ReplayClient) getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}

func main() {
	var (
		brokers     = flag.String("brokers", "localhost:9090,localhost:9091,localhost:9092", "Broker addresses")
		topic       = flag.String("topic", "market-data", "Topic name")
		symbol      = flag.String("symbol", "AAPL", "Symbol to replay")
		startOffset = flag.Uint64("from-offset", 0, "Start offset")
		endOffset   = flag.Uint64("to-offset", 1000000, "End offset")
		//startTime   = flag.Int64("from-time", 0, "Start timestamp (Unix nanos)")
		//endTime     = flag.Int64("to-time", 0, "End timestamp (Unix nanos)")
		accelerate = flag.Bool("accelerate", false, "Replay faster than realtime")
	)
	flag.Parse()

	brokerList := splitString(*brokers, ",")

	client := NewReplayClient(brokerList, *topic, *symbol, *startOffset, *endOffset, *accelerate)

	if err := client.Replay(); err != nil {
		log.Fatalf("Replay failed: %v", err)
	}
}

func splitString(s, sep string) []string {
	if s == "" {
		return []string{}
	}
	var result []string
	for _, part := range strings.Split(s, sep) {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
