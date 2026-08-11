//go:build tools

package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"market-data-platform/proto"
)

func getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}

func main() {
	testSymbols := []string{"AAPL", "MSFT", "GOOG", "AMZN", "TSLA", "JPM"}

	fmt.Println("Symbol -> Partition mapping:")
	for _, s := range testSymbols {
		fmt.Printf("  %s -> %d\n", s, getPartitionForSymbol(s))
	}
	fmt.Println()

	conn, err := grpc.Dial("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	client := marketdata.NewConsumerServiceClient(conn)

	for _, symbol := range testSymbols {
		partition := getPartitionForSymbol(symbol)

		fmt.Printf("\n🔍 Fetching from partition %d (%s):\n", partition, symbol)

		// First, get partition metadata using HighWatermark (true latest offset)
		ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
		info, err := client.Fetch(ctx1, &marketdata.FetchRequest{
			Topic:       "market-data",
			Partition:   partition,
			StartOffset: 0,
			MaxBytes:    1, // minimal request to get metadata
			MaxWaitMs:   100,
		})
		cancel1()

		if err != nil {
			fmt.Printf("❌ Error getting info: %v\n", err)
			continue
		}

		fmt.Printf("   Latest offset (high watermark): %d\n", info.HighWatermark)
		latest := info.HighWatermark

		if latest > 0 {
			// Fetch the last 5 events
			startOffset := latest - 5
			if startOffset < 0 {
				startOffset = 0
			}

			ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
			resp, err := client.Fetch(ctx2, &marketdata.FetchRequest{
				Topic:       "market-data",
				Partition:   partition,
				StartOffset: startOffset,
				MaxBytes:    1024 * 1024,
				MaxWaitMs:   1000,
			})
			cancel2()

			if err != nil {
				fmt.Printf("❌ Error fetching events: %v\n", err)
				continue
			}

			fmt.Printf("   Events: %d\n", len(resp.Events))
			fmt.Printf("   HighWatermark: %d\n", resp.HighWatermark)
			fmt.Printf("   Error: %v\n", resp.Error)

			if len(resp.Events) > 0 {
				fmt.Printf("   Last %d events:\n", len(resp.Events))
				for _, e := range resp.Events {
					trade := e.GetTrade()
					if trade != nil {
						side := "BUY"
						if trade.Side == marketdata.Trade_SELL {
							side = "SELL"
						}
						fmt.Printf("     %s: %s %d @ $%.2f (offset %d)\n",
							e.Symbol, side, trade.Quantity, trade.Price, e.SequenceNum)
					} else {
						fmt.Printf("     %s: init event (offset %d)\n", e.Symbol, e.SequenceNum)
					}
				}
			}
		} else {
			fmt.Printf("   No events in this partition\n")
		}
	}
}
