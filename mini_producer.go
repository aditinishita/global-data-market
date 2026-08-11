//go:build tools

package main

import (
	"context"
	"log"
	"time"

	"github.com/google/uuid"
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

	client := marketdata.NewProducerServiceClient(conn)

	event := &marketdata.MarketEvent{
		EventId:     uuid.New().String(),
		Symbol:      "TEST",
		SequenceNum: 1,
	}

	log.Println("⏳ Sending test produce...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	resp, err := client.Produce(ctx, &marketdata.ProduceRequest{
		Topic:  "market-data",
		Events: []*marketdata.MarketEvent{event},
	})
	cancel()

	if err != nil {
		log.Printf("❌ Error: %v", err)
	} else {
		log.Printf("✅ Success! Response: %+v", resp)
	}
}
