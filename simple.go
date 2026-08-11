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

func main() {
	conn, err := grpc.Dial("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// Try both possible client constructors
	client1 := marketdata.NewConsumerServiceClient(conn)

	// Try a direct fetch without any fancy logic
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := client1.Fetch(ctx, &marketdata.FetchRequest{
		Topic:       "market-data",
		Partition:   28,
		StartOffset: 0,
		MaxBytes:    1024 * 1024,
	})
	cancel()

	if err != nil {
		fmt.Printf("❌ Error: %v\n", err)
	} else {
		fmt.Printf("✅ Response: %d events, Error: %v, LastOffset: %d\n",
			len(resp.Events), resp.Error, resp.LastOffset)
		for i, e := range resp.Events {
			fmt.Printf("  Event %d: %s\n", i, e.Symbol)
		}
	}
}
