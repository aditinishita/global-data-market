package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"market-data-platform/proto"
)

// Advanced position tracking with Greeks
type Position struct {
	mu            sync.RWMutex
	Symbol        string
	LongShares    uint64
	ShortShares   uint64
	AvgLongPrice  float64
	AvgShortPrice float64
	LastPrice     float64
	RealizedPnL   float64
	UnrealizedPnL float64

	// Advanced risk metrics
	Delta float64 // Sensitivity to price
	Gamma float64 // Delta sensitivity
	Vega  float64 // Sensitivity to volatility
	Theta float64 // Time decay
	Rho   float64 // Interest rate sensitivity

	// Historical data for VaR
	PriceHistory      []float64
	Returns           []float64
	Volatility        float64
	VaR_95            float64 // Value at Risk (95%)
	VaR_99            float64 // Value at Risk (99%)
	ExpectedShortfall float64 // Conditional VaR

	// Position metrics
	Exposure   float64
	Leverage   float64
	Margin     float64
	StressLoss float64 // Loss under stress scenario

	LastTrade  string
	LastUpdate time.Time
	Trades     []Trade // Trade history
}

type Trade struct {
	Time     time.Time
	Side     string
	Quantity uint64
	Price    float64
	PnL      float64
}

type RiskMonitor struct {
	brokers    []string
	symbols    []string
	positions  sync.Map
	limits     sync.Map
	running    bool
	mu         sync.RWMutex
	consumerID string
	offsets    sync.Map
	wg         sync.WaitGroup
	eventCount uint64
	conn       *grpc.ClientConn

	// Market data for advanced calc
	riskFreeRate float64
	volatility   float64
	correlation  map[string]float64
}

func NewRiskMonitor(brokers []string, symbols []string) *RiskMonitor {
	rm := &RiskMonitor{
		brokers:      brokers,
		symbols:      symbols,
		consumerID:   fmt.Sprintf("risk-monitor-%d", time.Now().UnixNano()),
		riskFreeRate: 0.05, // 5% risk-free rate
		volatility:   0.20, // 20% annual volatility
		correlation:  make(map[string]float64),
	}

	// Initialize positions with price history
	for _, symbol := range symbols {
		pos := &Position{
			Symbol:       symbol,
			PriceHistory: make([]float64, 0, 100),
			Returns:      make([]float64, 0, 100),
			Trades:       make([]Trade, 0),
		}
		rm.positions.Store(symbol, pos)
		rm.limits.Store(symbol, 1000000.0) // $1M limit

		// Initialize correlation matrix (simplified)
		rm.correlation[symbol] = 0.7 // Default correlation
	}

	return rm
}

func (r *RiskMonitor) Start() error {
	r.mu.Lock()
	r.running = true
	r.mu.Unlock()

	log.Printf("🚀 Advanced Risk Monitor starting with ID: %s", r.consumerID)

	// Connect to broker with retry
	var err error
	for i := 0; i < 5; i++ {
		r.conn, err = grpc.Dial(r.brokers[0],
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(50*1024*1024)),
			grpc.WithBlock(),
		)
		if err == nil {
			break
		}
		log.Printf("⏳ Waiting for broker... (attempt %d/5)", i+1)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return fmt.Errorf("failed to connect to broker after retries: %v", err)
	}

	log.Printf("✅ Connected to broker at %s", r.brokers[0])

	// Start consumers for each symbol
	for _, symbol := range r.symbols {
		r.wg.Add(1)
		go r.consumeSymbol(symbol)
		time.Sleep(100 * time.Millisecond) // Stagger connections
	}

	// Start risk reporting
	r.wg.Add(1)
	go r.reportRisk()

	// Start VaR calculation
	r.wg.Add(1)
	go r.calculateVaR()

	return nil
}

func (r *RiskMonitor) consumeSymbol(symbol string) {
	defer r.wg.Done()

	partition := r.getPartitionForSymbol(symbol)
	client := marketdata.NewConsumerServiceClient(r.conn)

	var offset uint64 = 0
	retryCount := 0

	log.Printf("📡 Monitoring %s (partition %d)", symbol, partition)

	for {
		r.mu.RLock()
		if !r.running {
			r.mu.RUnlock()
			return
		}
		r.mu.RUnlock()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.Fetch(ctx, &marketdata.FetchRequest{
			ConsumerGroup: r.consumerID,
			Topic:         "market-data",
			Partition:     partition,
			StartOffset:   offset,
			MaxBytes:      50 * 1024 * 1024,
			MaxWaitMs:     1000,
		})
		cancel()

		if err != nil {
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.NotFound {
					retryCount++
					if retryCount%6 == 0 { // Log every 30 seconds
						log.Printf("⏳ Partition %d not ready for %s (retry %d)",
							partition, symbol, retryCount)
					}
					time.Sleep(5 * time.Second)
					continue
				}
			}
			log.Printf("⚠️ Fetch error for %s: %v", symbol, err)
			time.Sleep(time.Second)
			continue
		}

		if resp.Error != marketdata.ErrorCode_NONE {
			if resp.Error == marketdata.ErrorCode_PARTITION_NOT_FOUND {
				retryCount++
				if retryCount%6 == 0 {
					log.Printf("⏳ Partition %d not found for %s", partition, symbol)
				}
				time.Sleep(5 * time.Second)
				continue
			}
			log.Printf("⚠️ Broker error for %s: %v", symbol, resp.Error)
			time.Sleep(time.Second)
			continue
		}

		// Reset retry count on success
		retryCount = 0

		if len(resp.Events) > 0 {
			log.Printf("📥 Received %d events for %s", len(resp.Events), symbol)
			for _, event := range resp.Events {
				r.processEvent(event)
				r.mu.Lock()
				r.eventCount++
				r.mu.Unlock()
			}
			// Save offset
			offset = resp.LastOffset
			r.offsets.Store(fmt.Sprintf("%d", partition), offset)
		}
	}
}

func (r *RiskMonitor) processEvent(event *marketdata.MarketEvent) {
	posInterface, _ := r.positions.Load(event.Symbol)
	if posInterface == nil {
		return
	}
	pos := posInterface.(*Position)

	pos.mu.Lock()
	defer pos.mu.Unlock()

	switch payload := event.Payload.(type) {
	case *marketdata.MarketEvent_Trade:
		trade := payload.Trade

		// Update price history
		pos.PriceHistory = append(pos.PriceHistory, trade.Price)
		if len(pos.PriceHistory) > 100 {
			pos.PriceHistory = pos.PriceHistory[1:]
		}

		// Calculate returns for volatility
		if len(pos.PriceHistory) >= 2 {
			ret := math.Log(pos.PriceHistory[len(pos.PriceHistory)-1] /
				pos.PriceHistory[len(pos.PriceHistory)-2])
			pos.Returns = append(pos.Returns, ret)
			if len(pos.Returns) > 99 {
				pos.Returns = pos.Returns[1:]
			}

			// Calculate volatility (standard deviation of returns)
			if len(pos.Returns) > 1 {
				mean := 0.0
				for _, r := range pos.Returns {
					mean += r
				}
				mean /= float64(len(pos.Returns))

				variance := 0.0
				for _, r := range pos.Returns {
					variance += (r - mean) * (r - mean)
				}
				variance /= float64(len(pos.Returns) - 1)
				pos.Volatility = math.Sqrt(variance) * math.Sqrt(252) // Annualized
			}
		}

		// Record trade
		side := "BUY"
		if trade.Side == marketdata.Trade_SELL {
			side = "SELL"
		}

		newTrade := Trade{
			Time:     time.Now(),
			Side:     side,
			Quantity: trade.Quantity,
			Price:    trade.Price,
		}
		pos.Trades = append(pos.Trades, newTrade)
		if len(pos.Trades) > 50 {
			pos.Trades = pos.Trades[1:]
		}

		pos.LastTrade = fmt.Sprintf("%s %d @ $%.2f", side, trade.Quantity, trade.Price)

		// Update position
		switch trade.Side {
		case marketdata.Trade_BUY:
			if pos.ShortShares > 0 {
				covered := min(trade.Quantity, pos.ShortShares)
				pos.RealizedPnL += float64(covered) * (pos.AvgShortPrice - trade.Price)
				pos.ShortShares -= covered

				remaining := trade.Quantity - covered
				if remaining > 0 {
					pos.AvgLongPrice = (pos.AvgLongPrice*float64(pos.LongShares) +
						float64(remaining)*trade.Price) /
						float64(pos.LongShares+remaining)
					pos.LongShares += remaining
				}
			} else {
				pos.AvgLongPrice = (pos.AvgLongPrice*float64(pos.LongShares) +
					float64(trade.Quantity)*trade.Price) /
					float64(pos.LongShares+trade.Quantity)
				pos.LongShares += trade.Quantity
			}

		case marketdata.Trade_SELL:
			if pos.LongShares > 0 {
				covered := min(trade.Quantity, pos.LongShares)
				pos.RealizedPnL += float64(covered) * (trade.Price - pos.AvgLongPrice)
				pos.LongShares -= covered

				remaining := trade.Quantity - covered
				if remaining > 0 {
					pos.AvgShortPrice = (pos.AvgShortPrice*float64(pos.ShortShares) +
						float64(remaining)*trade.Price) /
						float64(pos.ShortShares+remaining)
					pos.ShortShares += remaining
				}
			} else {
				pos.AvgShortPrice = (pos.AvgShortPrice*float64(pos.ShortShares) +
					float64(trade.Quantity)*trade.Price) /
					float64(pos.ShortShares+trade.Quantity)
				pos.ShortShares += trade.Quantity
			}
		}

		pos.LastPrice = trade.Price
		r.updateGreeks(pos)
		r.updateRiskMetrics(pos)

	case *marketdata.MarketEvent_Quote:
		quote := payload.Quote
		pos.LastPrice = (quote.BidPrice + quote.AskPrice) / 2
		r.updateGreeks(pos)
		r.updateRiskMetrics(pos)
	}
}

func (r *RiskMonitor) updateGreeks(pos *Position) {
	// Simplified Greeks calculation
	// In production, use proper option pricing models

	// Delta: linear approximation for shares
	longDelta := float64(pos.LongShares)
	shortDelta := -float64(pos.ShortShares)
	pos.Delta = longDelta + shortDelta

	// Gamma: second-order sensitivity (simplified)
	if len(pos.PriceHistory) > 5 {
		priceChange := pos.PriceHistory[len(pos.PriceHistory)-1] -
			pos.PriceHistory[len(pos.PriceHistory)-5]
		if math.Abs(priceChange) > 0.01 {
			pos.Gamma = (pos.Delta - pos.Delta) / priceChange // Placeholder
		}
	}

	// Vega: volatility sensitivity (simplified)
	pos.Vega = float64(pos.LongShares+pos.ShortShares) * 0.01 * pos.LastPrice

	// Theta: time decay (minimal for stocks)
	pos.Theta = -0.01 * float64(pos.LongShares+pos.ShortShares) * pos.LastPrice / 365

	// Rho: interest rate sensitivity
	pos.Rho = float64(pos.LongShares+pos.ShortShares) * pos.LastPrice * 0.0001
}

func (r *RiskMonitor) updateRiskMetrics(pos *Position) {
	// Position exposure
	pos.Exposure = float64(pos.LongShares+pos.ShortShares) * pos.LastPrice

	// Leverage (assuming $1M capital)
	capital := 1000000.0
	pos.Leverage = pos.Exposure / capital

	// Margin requirement (simplified)
	pos.Margin = pos.Exposure * 0.15 // 15% margin

	// Stress loss (20% adverse move)
	pos.StressLoss = pos.Exposure * 0.2 * math.Abs(pos.Delta) / float64(pos.LongShares+pos.ShortShares+1)

	// Value at Risk calculations
	if len(pos.Returns) > 20 {
		sorted := make([]float64, len(pos.Returns))
		copy(sorted, pos.Returns)
		sort.Float64s(sorted)

		// VaR 95%
		idx95 := int(float64(len(sorted)) * 0.05)
		if idx95 >= len(sorted) {
			idx95 = len(sorted) - 1
		}
		pos.VaR_95 = -sorted[idx95] * pos.Exposure

		// VaR 99%
		idx99 := int(float64(len(sorted)) * 0.01)
		if idx99 >= len(sorted) {
			idx99 = len(sorted) - 1
		}
		pos.VaR_99 = -sorted[idx99] * pos.Exposure

		// Expected Shortfall (average of worst 5%)
		if idx95 > 0 {
			sum := 0.0
			for i := 0; i < idx95; i++ {
				sum += sorted[i]
			}
			pos.ExpectedShortfall = -(sum / float64(idx95)) * pos.Exposure
		}
	}

	// Unrealized PnL
	longValue := float64(pos.LongShares) * pos.LastPrice
	longCost := float64(pos.LongShares) * pos.AvgLongPrice
	shortValue := float64(pos.ShortShares) * pos.LastPrice
	shortCost := float64(pos.ShortShares) * pos.AvgShortPrice

	pos.UnrealizedPnL = (longValue - longCost) + (shortCost - shortValue)
}

func (r *RiskMonitor) reportRisk() {
	defer r.wg.Done()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		r.mu.RLock()
		if !r.running {
			r.mu.RUnlock()
			return
		}
		r.mu.RUnlock()

		fmt.Println("\n" + strings.Repeat("=", 80))
		fmt.Println("🔍 ADVANCED RISK MONITOR REPORT")
		fmt.Println(strings.Repeat("=", 80))
		fmt.Printf("📊 Total Events Processed: %d\n", r.eventCount)
		fmt.Println(strings.Repeat("-", 80))

		var totalExposure, totalPnL, totalVaR, totalStress float64
		var activeCount int

		// Collect all positions for portfolio view
		type PositionInfo struct {
			Symbol string
			*Position
		}
		positions := make([]PositionInfo, 0)

		r.positions.Range(func(key, value interface{}) bool {
			symbol := key.(string)
			pos := value.(*Position)

			pos.mu.RLock()
			defer pos.mu.RUnlock()

			if pos.LongShares > 0 || pos.ShortShares > 0 {
				activeCount++
				totalExposure += pos.Exposure
				totalPnL += pos.RealizedPnL + pos.UnrealizedPnL
				totalVaR += pos.VaR_95
				totalStress += pos.StressLoss

				positions = append(positions, PositionInfo{symbol, pos})
			}
			return true
		})

		if activeCount == 0 {
			fmt.Println("\n📭 No active positions - waiting for trades...")
			if r.eventCount == 0 {
				fmt.Println("⚠️  Still waiting for data from broker...")
				fmt.Println("\nTroubleshooting:")
				fmt.Println("1. Check if broker is running on port 9090")
				fmt.Println("2. Check if simulator is publishing trades")
				fmt.Println("3. Verify partitions are being created")
			}
		} else {
			// Sort by exposure for display
			sort.Slice(positions, func(i, j int) bool {
				return positions[i].Exposure > positions[j].Exposure
			})

			for _, p := range positions {
				fmt.Printf("\n📊 %s:\n", p.Symbol)
				fmt.Printf("   Position:  Long=%4d @ $%.2f, Short=%4d @ $%.2f\n",
					p.LongShares, p.AvgLongPrice, p.ShortShares, p.AvgShortPrice)
				fmt.Printf("   Last:      $%.2f\n", p.LastPrice)
				fmt.Printf("   PnL:       $%.2f (R: $%.2f, U: $%.2f)\n",
					p.RealizedPnL+p.UnrealizedPnL, p.RealizedPnL, p.UnrealizedPnL)
				fmt.Printf("   Exposure:  $%.2f (Leverage: %.2fx)\n", p.Exposure, p.Leverage)
				fmt.Printf("   Greeks:    Δ=%.0f, Γ=%.2f, Θ=%.2f, ν=%.2f\n",
					p.Delta, p.Gamma, p.Theta, p.Vega)
				fmt.Printf("   Risk:      VaR(95)=$%.2f, VaR(99)=$%.2f, ES=$%.2f\n",
					p.VaR_95, p.VaR_99, p.ExpectedShortfall)
				fmt.Printf("   Volatility: %.2f%% annualized\n", p.Volatility*100)
				fmt.Printf("   Margin:    $%.2f (Stress Loss: $%.2f)\n", p.Margin, p.StressLoss)

				// Show last few trades
				if len(p.Trades) > 0 {
					fmt.Printf("   Last trades:\n")
					start := 0
					if len(p.Trades) > 3 {
						start = len(p.Trades) - 3
					}
					for i := start; i < len(p.Trades); i++ {
						fmt.Printf("     [%s] %s %d @ $%.2f\n",
							p.Trades[i].Time.Format("15:04:05"),
							p.Trades[i].Side, p.Trades[i].Quantity, p.Trades[i].Price)
					}
				}

				// Check limits
				limitI, _ := r.limits.Load(p.Symbol)
				limit := limitI.(float64)

				if p.Exposure > limit {
					fmt.Printf("   ⚠️  RISK LIMIT EXCEEDED: $%.2f > $%.2f\n", p.Exposure, limit)
				}
				if p.VaR_95 > limit*0.1 {
					fmt.Printf("   ⚠️  VaR LIMIT EXCEEDED: $%.2f > $%.2f\n", p.VaR_95, limit*0.1)
				}
			}

			fmt.Println("\n" + strings.Repeat("-", 80))
			fmt.Printf("📈 PORTFOLIO SUMMARY:\n")
			fmt.Printf("   Active Positions: %d\n", activeCount)
			fmt.Printf("   Total Exposure:   $%.2f\n", totalExposure)
			fmt.Printf("   Total PnL:        $%.2f\n", totalPnL)
			fmt.Printf("   Portfolio VaR(95): $%.2f\n", totalVaR)
			fmt.Printf("   Stress Loss:      $%.2f\n", totalStress)

			// Portfolio diversification benefit
			if totalExposure > 0 {
				diversBenefit := (totalVaR / totalExposure) * 100
				fmt.Printf("   VaR/Exposure:     %.2f%%\n", diversBenefit)
			}
		}
		fmt.Println(strings.Repeat("=", 80))
	}
}

func (r *RiskMonitor) calculateVaR() {
	defer r.wg.Done()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		r.mu.RLock()
		if !r.running {
			r.mu.RUnlock()
			return
		}
		r.mu.RUnlock()

		// Advanced portfolio VaR calculation could go here
		// Using variance-covariance method, historical simulation, or Monte Carlo
	}
}

func (r *RiskMonitor) getPartitionForSymbol(symbol string) uint32 {
	hash := uint32(0)
	for _, c := range symbol {
		hash = 31*hash + uint32(c)
	}
	return hash % 64
}

func (r *RiskMonitor) Stop() {
	log.Println("Shutting down Advanced Risk Monitor...")
	r.mu.Lock()
	r.running = false
	r.mu.Unlock()

	r.wg.Wait()
	if r.conn != nil {
		r.conn.Close()
	}
	log.Printf("Risk Monitor stopped. Total events processed: %d", r.eventCount)
}

func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9090", "Broker address")
		symbols = flag.String("symbols", "AAPL,MSFT,GOOG,AMZN,META,TSLA,JPM,GS,V,MA,NFLX", "Symbols")
	)
	flag.Parse()

	monitor := NewRiskMonitor(
		splitString(*brokers, ","),
		splitString(*symbols, ","),
	)

	fmt.Println(strings.Repeat("=", 80))
	fmt.Println("🚀 ADVANCED RISK MONITOR - PRODUCTION GRADE")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Printf("Brokers: %v\n", monitor.brokers)
	fmt.Printf("Symbols: %v\n", monitor.symbols)
	fmt.Println(strings.Repeat("=", 80))

	if err := monitor.Start(); err != nil {
		log.Fatalf("Failed to start: %v", err)
	}

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	monitor.Stop()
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
