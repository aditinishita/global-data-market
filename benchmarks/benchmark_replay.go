package benchmarks

import (
    "fmt"
    "os"
    "testing"
    
    "market-data-platform/broker/partition"
    "market-data-platform/proto"
    "go.uber.org/zap"
)

func BenchmarkReplay_SequentialRead(b *testing.B) {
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
    
    // Pre-populate with 1M events
    const numEvents = 1000000
    b.Logf("Pre-populating with %d events...", numEvents)
    
    for i := 0; i < numEvents; i++ {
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
    
    // Benchmark sequential read (replay)
    for i := 0; i < b.N; i++ {
        offset := uint64(i % numEvents)
        _, err := log.Read(offset)
        if err != nil {
            b.Fatal(err)
        }
    }
}

func BenchmarkReplay_BatchRead(b *testing.B) {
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
    const numEvents = 1000000
    
    for i := 0; i < numEvents; i++ {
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
    
    batchSizes := []int{10, 100, 1000, 10000}
    
    for _, batchSize := range batchSizes {
        b.Run(fmt.Sprintf("BatchSize-%d", batchSize), func(b *testing.B) {
            b.ResetTimer()
            
            for i := 0; i < b.N; i++ {
                startOffset := uint64((i * batchSize) % (numEvents - batchSize))
                _, err := log.ReadRange(startOffset, startOffset+uint64(batchSize))
                if err != nil {
                    b.Fatal(err)
                }
            }
        })
    }
}

func BenchmarkReplay_Throughput(b *testing.B) {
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
    const numEvents = 1000000
    
    for i := 0; i < numEvents; i++ {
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
    
    // Measure replay throughput (events/sec)
    var totalEvents int64
    
    for i := 0; i < b.N; i++ {
        offset := uint64(i % (numEvents - 1000))
        events, err := log.ReadRange(offset, offset+1000)
        if err != nil {
            b.Fatal(err)
        }
        totalEvents += int64(len(events))
    }
    
    b.ReportMetric(float64(totalEvents)/b.Elapsed().Seconds(), "events/sec")
}