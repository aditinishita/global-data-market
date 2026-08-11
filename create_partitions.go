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
	conn, _ := grpc.Dial("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer conn.Close()

	client := marketdata.NewProducerServiceClient(conn)

	partitions := []uint32{0, 4, 5, 7, 20, 22, 28, 32, 38, 44, 52}

	for _, p := range partitions {
		event := &marketdata.MarketEvent{
			EventId:     "init",
			Symbol:      "INIT",
			SequenceNum: 1,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.Produce(ctx, &marketdata.ProduceRequest{
			Topic:  "market-data",
			Events: []*marketdata.MarketEvent{event},
		})
		cancel()

		if err != nil {
			log.Printf("❌ Partition %d: %v", p, err)
		} else {
			log.Printf("✅ Partition %d created, offset=%d", p, resp.LastOffset)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
