package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"market-data-platform/proto"
)

type PricingEngine struct {
	brokers    []string
	symbols    []string
	prices     sync.Map // symbol -> last price
	running    bool
	mu         sync.RWMutex
	consumerID string
	offsets    sync.Map // partition -> offset
	connPool   *grpc.ClientConn
	retryDelay time.Duration
	maxRetries int
}

func NewPricingEngine(brokers []string, symbols []string) *PricingEngine {
	return &PricingEngine{
		brokers:    brokers,
		symbols:    symbols,
		consumerID: fmt.Sprintf("pricing-engine-%d", time.Now().UnixNano()),
		retryDelay: time.Second,
		maxRetries: 30,
	}
}

func (p *PricingEngine) Start() error {
	p.mu.Lock()
	p.running = true
	p.mu.Unlock()

	// Create persistent connection pool
	if err := p.connect(); err != nil {
		return fmt.Errorf("failed to connect to broker: %v", err)
	}

	// Start consumer for each symbol
	for _, symbol := range p.symbols {
		go p.consumeSymbol(symbol)
	}

	// Print stats periodically
	go p.printStats()

	log.Printf("Pricing Engine started with consumer ID: %s", p.consumerID)
	return nil
}

func (p *PricingEngine) connect() error {
	// Use first broker for connection
	if len(p.brokers) == 0 {
		return fmt.Errorf("no brokers specified")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, p.brokers[0],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(20*1024*1024)),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to dial broker: %v", err)
	}

	p.connPool = conn
	return nil
}

func (p *PricingEngine) consumeSymbol(symbol string) {
	partition := p.getPartitionForSymbol(symbol)
	partitionKey := fmt.Sprintf("%d", partition)

	// Get last committed offset
	var offset uint64 = 0
	if val, ok := p.offsets.Load(partitionKey); ok {
		offset = val.(uint64)
	}

	client := marketdata.NewConsumerServiceClient(p.connPool)

	for {
		p.mu.RLock()
		if !p.running {
			p.mu.RUnlock()
			return
		}
		p.mu.RUnlock()

		// Fetch with retry logic for PARTITION_NOT_FOUND
		resp, err := p.fetchWithRetry(client, partition, offset)
		if err != nil {
			log.Printf("Failed to fetch for %s (partition %d): %v", symbol, partition, err)
			time.Sleep(p.retryDelay)
			continue
		}

		if resp == nil {
			continue
		}

		// Process events
		for _, event := range resp.Events {
			p.processEvent(event)
		}

		// Commit offset periodically
		if len(resp.Events) > 0 {
			offset = resp.LastOffset
			p.offsets.Store(partitionKey, offset)
		}
	}
}

func (p *PricingEngine) fetchWithRetry(client marketdata.ConsumerServiceClient, partition uint32, offset uint64) (*marketdata.FetchResponse, error) {
	var lastErr error

	for retries := 0; retries < p.maxRetries; retries++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		resp, err := client.Fetch(ctx, &marketdata.FetchRequest{
			ConsumerGroup: p.consumerID,
			Topic:         "market-data",
			Partition:     partition,
			StartOffset:   offset,
			MaxBytes:      10 * 1024 * 1024, // 10MB
			MaxWaitMs:     1000,
		})

		if err != nil {
			// Check if it's a gRPC error
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.NotFound {
					// Partition not found - wait and retry
					if retries == 0 {
						log.Printf("Partition %d not ready yet, waiting...", partition)
					}
					time.Sleep(p.retryDelay)
					continue
				}
			}
			lastErr = err
			time.Sleep(p.retryDelay)
			continue
		}

		if resp.Error != marketdata.ErrorCode_NONE {
			errorMsg := resp.Error.String()
			if strings.Contains(errorMsg, "PARTITION_NOT_FOUND") {
				if retries == 0 {
					log.Printf("Partition %d not found, retrying...", partition)
				}
				time.Sleep(p.retryDelay)
				continue
			}
			return nil, fmt.Errorf("broker error: %v", resp.Error)
		}

		return resp, nil
	}

	if lastErr != nil {
		return nil, fmt.Errorf("max retries exceeded, last error: %v", lastErr)
	}
	return nil, fmt.Errorf("max retries exceeded, partition %d still not available", partition)
}

func (p *PricingEngine) processEvent(event *marketdata.MarketEvent) {
	switch payload := event.Payload.(type) {
	case *marketdata.MarketEvent_Trade:
		p.prices.Store(event.Symbol, payload.Trade.Price)
		log.Printf("[%s] TRADE: $%.2f", event.Symbol, payload.Trade.Price)

	case *marketdata.MarketEvent_Quote:
		midPrice := (payload.Quote.BidPrice + payload.Quote.AskPrice) / 2
		p.prices.Store(event.Symbol, midPrice)
		log.Printf("[%s] QUOTE: bid=%.2f ask=%.2f mid=%.2f",
			event.Symbol, payload.Quote.BidPrice, payload.Quote.AskPrice, midPrice)

	case *marketdata.MarketEvent_OrderbookDelta:
		// Optional: track order book
		if payload.OrderbookDelta.Level == 1 {
			log.Printf("[%s] ORDERBOOK L1: %.2f", event.Symbol, payload.OrderbookDelta.Price)
		}

	case *marketdata.MarketEvent_Status:
		log.Printf("[%s] STATUS: %s", event.Symbol, payload.Status.Status)
	}
}

func (p *PricingEngine) getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}

func (p *PricingEngine) printStats() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		p.mu.RLock()
		if !p.running {
			p.mu.RUnlock()
			return
		}
		p.mu.RUnlock()

		log.Println("=== Pricing Engine Stats ===")
		priceCount := 0
		p.prices.Range(func(key, value interface{}) bool {
			log.Printf("%s: $%.2f", key, value)
			priceCount++
			return true
		})

		if priceCount == 0 {
			log.Println("Waiting for data...")
		}
	}
}

func (p *PricingEngine) Stop() {
	p.mu.Lock()
	p.running = false
	p.mu.Unlock()

	if p.connPool != nil {
		p.connPool.Close()
	}

	log.Println("Pricing Engine stopped")
}

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9090", "Broker address (comma-separated)")
		symbols = flag.String("symbols", "AAPL,MSFT,GOOG,AMZN,META,TSLA", "Symbols to track")
	)
	flag.Parse()

	brokerList := splitString(*brokers, ",")
	symbolList := splitString(*symbols, ",")

	if len(brokerList) == 0 {
		log.Fatal("No brokers specified")
	}

	engine := NewPricingEngine(brokerList, symbolList)

	log.Println("=" + strings.Repeat("=", 50))
	log.Println("PRICING ENGINE")
	log.Println("=" + strings.Repeat("=", 50))
	log.Printf("Brokers: %v", brokerList)
	log.Printf("Tracking symbols: %v", symbolList)
	log.Println("=" + strings.Repeat("=", 50))

	if err := engine.Start(); err != nil {
		log.Fatalf("Failed to start: %v", err)
	}

	// Graceful shutdown on interrupt
	<-make(chan struct{})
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
