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
	conn, err := grpc.Dial("localhost:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	client := marketdata.NewConsumerServiceClient(conn)

	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.Fetch(ctx, &marketdata.FetchRequest{
			Topic:       "market-data",
			Partition:   28, // AAPL's partition
			StartOffset: 0,
			MaxBytes:    1024 * 1024,
		})
		cancel()

		if err != nil {
			log.Printf("Error: %v", err)
		} else {
			log.Printf("Response: %d events, Error: %v", len(resp.Events), resp.Error)
			for _, e := range resp.Events {
				log.Printf("Event: %s", e.Symbol)
			}
		}
		time.Sleep(2 * time.Second)
	}
}
