package main

import (
    "context"
    "flag"
    "fmt"
    "log"
    "math/rand"
    "strings"
    "sync"
    "time"
    
    "market-data-platform/proto"
    "github.com/google/uuid"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
    "google.golang.org/grpc/status"
    "google.golang.org/grpc/codes"
)

type FeedSimulator struct {
    brokers     []string
    symbols     []string
    exchanges   []string
    eventRate   int
    running     bool
    mu          sync.RWMutex
    conns       []*grpc.ClientConn
    producers   []marketdata.ProducerServiceClient
    eventCount  uint64
    startTime   time.Time
    connected   bool
    successCount uint64
    failCount    uint64
}

func NewFeedSimulator(brokers []string, symbols, exchanges []string, eventRate int) *FeedSimulator {
    return &FeedSimulator{
        brokers:     brokers,
        symbols:     symbols,
        exchanges:   exchanges,
        eventRate:   eventRate,
        successCount: 0,
        failCount:    0,
    }
}

func (fs *FeedSimulator) Connect() error {
    if len(fs.brokers) == 0 {
        return fmt.Errorf("no brokers specified")
    }
    
    log.Printf("🔌 Attempting to connect to brokers: %v", fs.brokers)
    
    for _, addr := range fs.brokers {
        log.Printf("Connecting to %s...", addr)
        
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        conn, err := grpc.DialContext(ctx, addr,
            grpc.WithTransportCredentials(insecure.NewCredentials()),
            grpc.WithBlock(),
            grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(20*1024*1024)),
        )
        cancel()
        
        if err != nil {
            log.Printf("⚠️ Failed to connect to %s: %v", addr, err)
            continue
        }
        
        fs.conns = append(fs.conns, conn)
        client := marketdata.NewProducerServiceClient(conn)
        fs.producers = append(fs.producers, client)
        
        // Test connection with a valid request
        testCtx, testCancel := context.WithTimeout(context.Background(), 2*time.Second)
        testEvent := &marketdata.MarketEvent{
            EventId:      "test-connection",
            Symbol:       "TEST",
            SequenceNum:  0,
        }
        resp, testErr := client.Produce(testCtx, &marketdata.ProduceRequest{
            Topic:   "market-data",
            Events:  []*marketdata.MarketEvent{testEvent},
        })
        testCancel()
        
        if testErr != nil {
            log.Printf("⚠️ Connection test failed for %s: %v", addr, testErr)
            conn.Close()
            fs.conns = fs.conns[:len(fs.conns)-1]
            fs.producers = fs.producers[:len(fs.producers)-1]
            continue
        }
        
        if resp.Error != marketdata.ErrorCode_NONE {
            log.Printf("⚠️ Broker returned error: %v", resp.Error)
        } else {
            log.Printf("✅ Successfully connected to broker at %s (test offset: %d)", 
                addr, resp.LastOffset)
        }
        fs.connected = true
    }
    
    if len(fs.producers) == 0 {
        return fmt.Errorf("failed to connect to any broker")
    }
    
    return nil
}

func (fs *FeedSimulator) Start() {
    fs.mu.Lock()
    fs.running = true
    fs.startTime = time.Now()
    fs.mu.Unlock()
    
    if !fs.connected {
        log.Printf("⚠️ WARNING: Running without broker connection - events will not be published")
    }
    
    delay := time.Second / time.Duration(fs.eventRate)
    
    for _, symbol := range fs.symbols {
        go fs.generateEvents(symbol, delay)
    }
    
    // Start stats reporter
    go fs.reportStats()
    
    log.Printf("🚀 Started %d event generators at %d events/sec", len(fs.symbols), fs.eventRate)
}

func (fs *FeedSimulator) generateEvents(symbol string, delay time.Duration) {
    ticker := time.NewTicker(delay)
    defer ticker.Stop()
    
    basePrice := 100.0 + rand.Float64()*150
    lastSide := marketdata.Trade_BUY
    
    for range ticker.C {
        fs.mu.RLock()
        if !fs.running {
            fs.mu.RUnlock()
            return
        }
        fs.mu.RUnlock()
        
        // Random walk price
        priceChange := (rand.Float64() - 0.5) * 0.5
        basePrice += priceChange
        if basePrice < 10 {
            basePrice = 10
        }
        
        // Alternate sides for realistic trading
        if rand.Float64() < 0.4 {
            if lastSide == marketdata.Trade_BUY {
                lastSide = marketdata.Trade_SELL
            } else {
                lastSide = marketdata.Trade_BUY
            }
        }
        
        event := &marketdata.MarketEvent{
            EventId:              uuid.New().String(),
            Symbol:               symbol,
            ExchangeId:           fs.exchanges[rand.Intn(len(fs.exchanges))],
            SequenceNum:          fs.eventCount + 1,
            ExchangeTimestamp:    uint64(time.Now().UnixNano()),
            FeedHandlerTimestamp: uint64(time.Now().UnixNano()),
            BrokerTimestamp:      0,
            Metadata:             map[string]string{"generator": "simulator"},
            Payload: &marketdata.MarketEvent_Trade{
                Trade: &marketdata.Trade{
                    Price:     basePrice,
                    Quantity:  uint64(rand.Intn(1000) + 100),
                    TradeId:   uuid.New().String(),
                    Side:      lastSide,
                    Condition: marketdata.Trade_TradeCondition(rand.Intn(3)),
                },
            },
        }
        
        partition := fs.getPartitionForSymbol(symbol)
        
        // Publish to broker if connected
        if len(fs.producers) > 0 {
            brokerIdx := rand.Intn(len(fs.producers))
            
            ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
            resp, err := fs.producers[brokerIdx].Produce(ctx, &marketdata.ProduceRequest{
                Topic:     "market-data",
                Partition: partition,
                Events:    []*marketdata.MarketEvent{event},
            })
            cancel()
            
            fs.mu.Lock()
            if err != nil {
                fs.failCount++
                fs.mu.Unlock()
                
                if st, ok := status.FromError(err); ok {
                    switch st.Code() {
                    case codes.Unavailable:
                        log.Printf("❌ Broker %s unavailable", fs.brokers[brokerIdx])
                        fs.connected = false
                    case codes.DeadlineExceeded:
                        log.Printf("⏱️  Timeout for %s", symbol)
                    default:
                        log.Printf("❌ Failed: %s - %v", symbol, err)
                    }
                } else {
                    log.Printf("❌ Failed: %s - %v", symbol, err)
                }
            } else {
                fs.successCount++
                fs.eventCount++
                fs.mu.Unlock()
                
                if resp.Error != marketdata.ErrorCode_NONE {
                    log.Printf("⚠️ Broker error for %s: %v", symbol, resp.Error)
                } else {
                    side := "BUY"
                    if lastSide == marketdata.Trade_SELL {
                        side = "SELL"
                    }
                    log.Printf("📊 Published %s: %s %d @ $%.2f (part %d) [offsets: %d-%d]", 
                        symbol, side, event.GetTrade().Quantity, basePrice, partition,
                        resp.BaseOffset, resp.LastOffset)
                }
            }
        } else {
            side := "BUY"
            if lastSide == marketdata.Trade_SELL {
                side = "SELL"
            }
            log.Printf("📊 [LOCAL] %s: %s %d @ $%.2f", symbol, side, event.GetTrade().Quantity, basePrice)
            fs.mu.Lock()
            fs.eventCount++
            fs.mu.Unlock()
        }
    }
}

func (fs *FeedSimulator) reportStats() {
    ticker := time.NewTicker(10 * time.Second)
    defer ticker.Stop()
    
    for range ticker.C {
        fs.mu.RLock()
        if !fs.running {
            fs.mu.RUnlock()
            return
        }
        success := fs.successCount
        fail := fs.failCount
        total := fs.eventCount
        fs.mu.RUnlock()
        
        if total > 0 {
            successRate := float64(success) / float64(total) * 100
            log.Printf("📈 Stats: total=%d, success=%d, fail=%d (%.1f%%)", 
                total, success, fail, successRate)
        }
    }
}

func (fs *FeedSimulator) getPartitionForSymbol(symbol string) uint32 {
    hash := uint32(0)
    for _, c := range symbol {
        hash = 31*hash + uint32(c)
    }
    return hash % 64
}

func (fs *FeedSimulator) Stop() {
    fs.mu.Lock()
    fs.running = false
    fs.mu.Unlock()
    
    for _, conn := range fs.conns {
        conn.Close()
    }
    
    fs.mu.RLock()
    log.Printf("📊 Simulator stopped. Total: %d, Success: %d, Fail: %d", 
        fs.eventCount, fs.successCount, fs.failCount)
    fs.mu.RUnlock()
}

func main() {
    var (
        brokers   = flag.String("brokers", "localhost:9090", "Broker addresses (comma-separated)")
        symbols   = flag.String("symbols", "AAPL,MSFT,GOOG,AMZN,META,TSLA,JPM,GS,V,MA,NFLX", "Symbols to simulate")
        exchanges = flag.String("exchanges", "NYSE,NASDAQ,CME", "Exchanges")
        rate      = flag.Int("rate", 5, "Events per second")
    )
    flag.Parse()
    
    brokerList := splitString(*brokers, ",")
    symbolList := splitString(*symbols, ",")
    exchangeList := splitString(*exchanges, ",")
    
    log.Println("=" + strings.Repeat("=", 80))
    log.Println("🚀 MARKET DATA SIMULATOR v2")
    log.Println("=" + strings.Repeat("=", 80))
    log.Printf("Brokers: %v", brokerList)
    log.Printf("Symbols: %v", symbolList)
    log.Printf("Rate: %d events/sec", *rate)
    log.Println("=" + strings.Repeat("=", 80))
    
    sim := NewFeedSimulator(brokerList, symbolList, exchangeList, *rate)
    
    if err := sim.Connect(); err != nil {
        log.Fatalf("❌ Failed to connect: %v", err)
    }
    
    sim.Start()
    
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