//go:build tools

package main

import (
	"context"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"market-data-platform/proto"
)

func main() {
	log.Println("🔌 Connecting to broker...")

	conn, err := grpc.Dial("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("❌ Failed to connect: %v", err)
	}
	defer conn.Close()

	log.Println("✅ Connected to broker")

	client := marketdata.NewConsumerServiceClient(conn)

	partitions := []uint32{0, 4, 5, 7, 20, 22, 28, 32, 38, 44, 52}

	log.Println("🔍 Fetching latest events from all partitions...")

	for {
		for _, part := range partitions {
			// First, get the partition metadata to know the latest offset
			ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
			resp1, err := client.Fetch(ctx1, &marketdata.FetchRequest{
				Topic:       "market-data",
				Partition:   part,
				StartOffset: 0,
				MaxBytes:    1, // Just want the metadata
				MaxWaitMs:   100,
			})
			cancel1()

			if err != nil {
				log.Printf("❌ Partition %d error: %v", part, err)
				continue
			}

			// If there are events, fetch them
			if resp1.LastOffset > 0 {
				// Fetch last 5 events
				startOffset := resp1.LastOffset - 5
				if startOffset < 0 {
					startOffset = 0
				}

				ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
				resp2, err := client.Fetch(ctx2, &marketdata.FetchRequest{
					Topic:       "market-data",
					Partition:   part,
					StartOffset: startOffset,
					MaxBytes:    1024 * 1024,
					MaxWaitMs:   1000,
				})
				cancel2()

				if err == nil && len(resp2.Events) > 0 {
					log.Printf("✅ Partition %d has %d recent events (last offset: %d)",
						part, len(resp2.Events), resp1.LastOffset)
					for _, e := range resp2.Events { // Removed unused variable i
						trade := e.GetTrade()
						if trade != nil {
							side := "BUY"
							if trade.Side == marketdata.Trade_SELL {
								side = "SELL"
							}
							log.Printf("   %s: %s %d @ $%.2f",
								e.Symbol, side, trade.Quantity, trade.Price)
						}
					}
				}
			} else {
				log.Printf("⏳ Partition %d: No events yet (last offset: %d)", part, resp1.LastOffset)
			}
		}
		log.Println("----------------------------------------")
		time.Sleep(5 * time.Second)
	}
}
