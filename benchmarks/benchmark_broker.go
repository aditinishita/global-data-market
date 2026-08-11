package benchmarks

import (
    "fmt"
    "os"
    "testing"
    
    "market-data-platform/broker/partition"
    "market-data-platform/proto"
    "go.uber.org/zap"
)

func BenchmarkBroker_Append(b *testing.B) {
    logger, _ := zap.NewDevelopment()
    
    tmpDir, err := os.MkdirTemp("", "benchmark-*")
    if err != nil {
        b.Fatal(err)
    }
    defer os.RemoveAll(tmpDir)
    
    log, err := partition.NewLog("benchmark-topic", 0, tmpDir, logger.Sugar())
    if err != nil {
        b.Fatal(err)
    }
    defer log.Close()
    
    event := &marketdata.MarketEvent{
        EventId:     "test-event",
        Symbol:      "AAPL",
        ExchangeId:  "NASDAQ",
        SequenceNum: 1,
        Payload: &marketdata.MarketEvent_Trade{
            Trade: &marketdata.Trade{
                Price:    150.25,
                Quantity: 100,
                TradeId:  "trade123",
            },
        },
    }
    
    b.ResetTimer()
    
    for i := 0; i < b.N; i++ {
        event.SequenceNum = uint64(i + 1)
        _, err := log.Append(event)
        if err != nil {
            b.Fatal(err)
        }
    }
}

func BenchmarkBroker_Read(b *testing.B) {
    logger, _ := zap.NewDevelopment()
    
    tmpDir, err := os.MkdirTemp("", "benchmark-*")
    if err != nil {
        b.Fatal(err)
    }
    defer os.RemoveAll(tmpDir)
    
    log, err := partition.NewLog("benchmark-topic", 0, tmpDir, logger.Sugar())
    if err != nil {
        b.Fatal(err)
    }
    defer log.Close()
    
    // Pre-populate with events
    for i := 0; i < 100000; i++ {
        event := &marketdata.MarketEvent{
            EventId:     fmt.Sprintf("event-%d", i),
            Symbol:      "AAPL",
            ExchangeId:  "NASDAQ",
            SequenceNum: uint64(i + 1),
        }
        
        _, err := log.Append(event)
        if err != nil {
            b.Fatal(err)
        }
    }
    
    b.ResetTimer()
    
    for i := 0; i < b.N; i++ {
        offset := uint64(i % 100000)
        _, err := log.Read(offset)
        if err != nil {
            b.Fatal(err)
        }
    }
}

func BenchmarkBroker_BatchAppend(b *testing.B) {
    logger, _ := zap.NewDevelopment()
    
    tmpDir, err := os.MkdirTemp("", "benchmark-*")
    if err != nil {
        b.Fatal(err)
    }
    defer os.RemoveAll(tmpDir)
    
    log, err := partition.NewLog("benchmark-topic", 0, tmpDir, logger.Sugar())
    if err != nil {
        b.Fatal(err)
    }
    defer log.Close()
    
    batchSizes := []int{1, 10, 100, 1000}
    
    for _, batchSize := range batchSizes {
        b.Run(fmt.Sprintf("BatchSize-%d", batchSize), func(b *testing.B) {
            events := make([]*marketdata.MarketEvent, batchSize)
            
            for j := 0; j < batchSize; j++ {
                events[j] = &marketdata.MarketEvent{
                    EventId:     fmt.Sprintf("event-%d", j),
                    Symbol:      "AAPL",
                    ExchangeId:  "NASDAQ",
                    SequenceNum: uint64(j + 1),
                }
            }
            
            b.ResetTimer()
            
            for i := 0; i < b.N; i++ {
                for j := 0; j < batchSize; j++ {
                    events[j].SequenceNum = uint64(i*batchSize + j + 1)
                    _, err := log.Append(events[j])
                    if err != nil {
                        b.Fatal(err)
                    }
                }
            }
        })
    }
}

func BenchmarkBroker_Throughput(b *testing.B) {
    logger, _ := zap.NewDevelopment()
    
    tmpDir, err := os.MkdirTemp("", "benchmark-*")
    if err != nil {
        b.Fatal(err)
    }
    defer os.RemoveAll(tmpDir)
    
    log, err := partition.NewLog("benchmark-topic", 0, tmpDir, logger.Sugar())
    if err != nil {
        b.Fatal(err)
    }
    defer log.Close()
    
    event := &marketdata.MarketEvent{
        Symbol:      "AAPL",
        ExchangeId:  "NASDAQ",
        Payload: &marketdata.MarketEvent_Trade{
            Trade: &marketdata.Trade{
                Price:    150.25,
                Quantity: 100,
            },
        },
    }
    
    b.ResetTimer()
    
    // Measure throughput in events/sec
    for i := 0; i < b.N; i++ {
        event.SequenceNum = uint64(i + 1)
        _, err := log.Append(event)
        if err != nil {
            b.Fatal(err)
        }
    }
}