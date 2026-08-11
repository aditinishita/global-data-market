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
	"sync"
	"time"
)

type AnalyticsPipeline struct {
	brokers    []string
	symbols    []string
	running    bool
	mu         sync.RWMutex
	consumerID string
	offset     map[string]uint64

	// Analytics data
	vwap       sync.Map // symbol -> VWAP calculator
	volatility sync.Map // symbol -> volatility calculator
	volume     sync.Map // symbol -> volume counter
	trades     sync.Map // symbol -> trade count
}

type VWAPCalculator struct {
	totalPrice  float64
	totalVolume uint64
	mu          sync.RWMutex
}

type VolatilityCalculator struct {
	prices    []float64
	lastPrice float64
	mu        sync.RWMutex
}

type VolumeCounter struct {
	buyVolume   uint64
	sellVolume  uint64
	totalVolume uint64
	mu          sync.RWMutex
}

func NewAnalyticsPipeline(brokers []string, symbols []string) *AnalyticsPipeline {
	ap := &AnalyticsPipeline{
		brokers:    brokers,
		symbols:    symbols,
		consumerID: "analytics-pipeline-1",
		offset:     make(map[string]uint64),
	}

	// Initialize analytics for each symbol
	for _, symbol := range symbols {
		ap.vwap.Store(symbol, &VWAPCalculator{})
		ap.volatility.Store(symbol, &VolatilityCalculator{
			prices: make([]float64, 0, 1000),
		})
		ap.volume.Store(symbol, &VolumeCounter{})
		ap.trades.Store(symbol, uint64(0))
	}

	return ap
}

func (ap *AnalyticsPipeline) Start() error {
	ap.mu.Lock()
	ap.running = true
	ap.mu.Unlock()

	// Start consumer for each symbol
	for _, symbol := range ap.symbols {
		go ap.consumeSymbol(symbol)
	}

	// Print analytics periodically
	go ap.printAnalytics()

	return nil
}

func (ap *AnalyticsPipeline) consumeSymbol(symbol string) {
	partition := ap.getPartitionForSymbol(symbol)
	key := fmt.Sprintf("%s-%d", symbol, partition)

	offset := ap.offset[key]

	for {
		ap.mu.RLock()
		if !ap.running {
			ap.mu.RUnlock()
			return
		}
		ap.mu.RUnlock()

		conn, err := grpc.Dial(ap.brokers[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		client := marketdata.NewConsumerServiceClient(conn)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.Fetch(ctx, &marketdata.FetchRequest{
			ConsumerGroup: ap.consumerID,
			Topic:         "market-data",
			Partition:     partition,
			StartOffset:   offset,
			MaxBytes:      10 * 1024 * 1024,
			MaxWaitMs:     1000,
		})
		cancel()
		conn.Close()

		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		for _, event := range resp.Events {
			ap.processEvent(event)
		}
		if len(resp.Events) > 0 {
			offset = resp.LastOffset
		}

		ap.offset[key] = offset
	}
}

func (ap *AnalyticsPipeline) processEvent(event *marketdata.MarketEvent) {
	switch payload := event.Payload.(type) {
	case *marketdata.MarketEvent_Trade:
		// Update VWAP
		if vwapI, ok := ap.vwap.Load(event.Symbol); ok {
			vwap := vwapI.(*VWAPCalculator)
			vwap.mu.Lock()
			vwap.totalPrice += payload.Trade.Price * float64(payload.Trade.Quantity)
			vwap.totalVolume += payload.Trade.Quantity
			vwap.mu.Unlock()
		}

		// Update volatility
		if volI, ok := ap.volatility.Load(event.Symbol); ok {
			vol := volI.(*VolatilityCalculator)
			vol.mu.Lock()
			vol.prices = append(vol.prices, payload.Trade.Price)
			if len(vol.prices) > 1000 {
				vol.prices = vol.prices[1:]
			}
			vol.lastPrice = payload.Trade.Price
			vol.mu.Unlock()
		}

		// Update volume
		if volI, ok := ap.volume.Load(event.Symbol); ok {
			volume := volI.(*VolumeCounter)
			volume.mu.Lock()
			volume.totalVolume += payload.Trade.Quantity
			if payload.Trade.Side == marketdata.Trade_BUY {
				volume.buyVolume += payload.Trade.Quantity
			} else {
				volume.sellVolume += payload.Trade.Quantity
			}
			volume.mu.Unlock()
		}

		// Update trade count
		if countI, ok := ap.trades.Load(event.Symbol); ok {
			count := countI.(uint64)
			ap.trades.Store(event.Symbol, count+1)
		}
	}
}

func (ap *AnalyticsPipeline) printAnalytics() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		ap.mu.RLock()
		if !ap.running {
			ap.mu.RUnlock()
			return
		}
		ap.mu.RUnlock()

		log.Println("=== Analytics Pipeline Report ===")

		for _, symbol := range ap.symbols {
			// VWAP
			vwapI, _ := ap.vwap.Load(symbol)
			vwap := vwapI.(*VWAPCalculator)
			vwap.mu.RLock()
			var vwapValue float64
			if vwap.totalVolume > 0 {
				vwapValue = vwap.totalPrice / float64(vwap.totalVolume)
			}
			vwap.mu.RUnlock()

			// Volatility
			volI, _ := ap.volatility.Load(symbol)
			vol := volI.(*VolatilityCalculator)
			vol.mu.RLock()
			var volatility float64
			if len(vol.prices) > 1 {
				// Simple volatility calculation
				mean := 0.0
				for _, p := range vol.prices {
					mean += p
				}
				mean /= float64(len(vol.prices))

				variance := 0.0
				for _, p := range vol.prices {
					diff := p - mean
					variance += diff * diff
				}
				variance /= float64(len(vol.prices))
				volatility = variance
			}
			vol.mu.RUnlock()

			// Volume
			volI, _ = ap.volume.Load(symbol)
			volume := volI.(*VolumeCounter)
			volume.mu.RLock()
			buyVolume := volume.buyVolume
			sellVolume := volume.sellVolume
			totalVolume := volume.totalVolume
			volume.mu.RUnlock()

			// Trade count
			countI, _ := ap.trades.Load(symbol)
			tradeCount := countI.(uint64)

			log.Printf("%s: Trades=%d VWAP=%.2f Volatility=%.4f Volume=%d (Buy=%d Sell=%d)",
				symbol, tradeCount, vwapValue, volatility, totalVolume, buyVolume, sellVolume)
		}
	}
}

func (ap *AnalyticsPipeline) getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}

func (ap *AnalyticsPipeline) Stop() {
	ap.mu.Lock()
	ap.running = false
	ap.mu.Unlock()
}

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9090,localhost:9091,localhost:9092", "Broker addresses")
		symbols = flag.String("symbols", "AAPL,MSFT,GOOG,AMZN,META,TSLA,JPM,GS,V,MA,NFLX", "Symbols to analyze")
	)
	flag.Parse()

	brokerList := splitString(*brokers, ",")
	symbolList := splitString(*symbols, ",")

	pipeline := NewAnalyticsPipeline(brokerList, symbolList)

	log.Printf("Starting Analytics Pipeline")
	log.Printf("Analyzing symbols: %v", symbolList)

	if err := pipeline.Start(); err != nil {
		log.Fatalf("Failed to start: %v", err)
	}

	// Run until interrupted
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
