package main

import (
    "math/rand"
    "sync"
    "time"
    
    "market-data-platform/proto"
    "github.com/google/uuid"
)

type EventGenerator struct {
    symbols     []string
    exchanges   []string
    mu          sync.RWMutex
    generators  map[string]*SymbolGenerator
}

type SymbolGenerator struct {
    symbol         string
    lastPrice      float64
    lastBid        float64
    lastAsk        float64
    volatility     float64
    sequenceNum    uint64
    exchange       string
    lastUpdateTime time.Time
}

func NewEventGenerator(symbols, exchanges []string) *EventGenerator {
    eg := &EventGenerator{
        symbols:    symbols,
        exchanges:  exchanges,
        generators: make(map[string]*SymbolGenerator),
    }
    
    rand.Seed(time.Now().UnixNano())
    
    // Initialize generators
    for _, symbol := range symbols {
        exchange := exchanges[rand.Intn(len(exchanges))]
        price := 100.0 + rand.Float64()*900
        
        eg.generators[symbol] = &SymbolGenerator{
            symbol:      symbol,
            lastPrice:   price,
            lastBid:     price - 0.05,
            lastAsk:     price + 0.05,
            volatility:  0.01 + rand.Float64()*0.04,
            exchange:    exchange,
        }
    }
    
    return eg
}

func (eg *EventGenerator) GenerateTrade(symbol string) *marketdata.MarketEvent {
    eg.mu.Lock()
    defer eg.mu.Unlock()
    
    gen := eg.generators[symbol]
    gen.sequenceNum++
    
    // Random walk price
    change := (rand.Float64()*2 - 1) * gen.volatility * gen.lastPrice
    gen.lastPrice += change
    if gen.lastPrice < 0.01 {
        gen.lastPrice = 0.01
    }
    
    // Update bid/ask
    spread := 0.01 + rand.Float64()*0.04
    gen.lastBid = gen.lastPrice - spread/2
    gen.lastAsk = gen.lastPrice + spread/2
    
    now := time.Now()
    
    event := &marketdata.MarketEvent{
        EventId:              uuid.New().String(),
        Symbol:               symbol,
        ExchangeId:           gen.exchange,
        SequenceNum:          gen.sequenceNum,
        ExchangeTimestamp:    uint64(now.UnixNano()),
        FeedHandlerTimestamp: uint64(now.UnixNano()),
        BrokerTimestamp:      0,
        Metadata: map[string]string{
            "generator": "event_generator",
            "type":      "trade",
        },
    }
    
    event.Payload = &marketdata.MarketEvent_Trade{
        Trade: &marketdata.Trade{
            Price:     gen.lastPrice,
            Quantity:  uint64(rand.Intn(10000) + 100),
            TradeId:   uuid.New().String(),
            Side:      marketdata.Trade_TradeSide(rand.Intn(3)),
            Condition: marketdata.Trade_TradeCondition(rand.Intn(4)),
        },
    }
    
    return event
}

func (eg *EventGenerator) GenerateQuote(symbol string) *marketdata.MarketEvent {
    eg.mu.Lock()
    defer eg.mu.Unlock()
    
    gen := eg.generators[symbol]
    gen.sequenceNum++
    
    now := time.Now()
    
    event := &marketdata.MarketEvent{
        EventId:              uuid.New().String(),
        Symbol:               symbol,
        ExchangeId:           gen.exchange,
        SequenceNum:          gen.sequenceNum,
        ExchangeTimestamp:    uint64(now.UnixNano()),
        FeedHandlerTimestamp: uint64(now.UnixNano()),
        BrokerTimestamp:      0,
        Metadata: map[string]string{
            "generator": "event_generator",
            "type":      "quote",
        },
    }
    
    event.Payload = &marketdata.MarketEvent_Quote{
        Quote: &marketdata.QuoteUpdate{
            BidPrice: gen.lastBid,
            AskPrice: gen.lastAsk,
            BidSize:  uint64(rand.Intn(10000) + 1000),
            AskSize:  uint64(rand.Intn(10000) + 1000),
            QuoteId:  uuid.New().String(),
            Type:     marketdata.QuoteUpdate_BEST_BID_ASK,
        },
    }
    
    return event
}

func (eg *EventGenerator) GenerateOrderBookDelta(symbol string, level uint32) *marketdata.MarketEvent {
    eg.mu.Lock()
    defer eg.mu.Unlock()
    
    gen := eg.generators[symbol]
    gen.sequenceNum++
    
    now := time.Now()
    
    event := &marketdata.MarketEvent{
        EventId:              uuid.New().String(),
        Symbol:               symbol,
        ExchangeId:           gen.exchange,
        SequenceNum:          gen.sequenceNum,
        ExchangeTimestamp:    uint64(now.UnixNano()),
        FeedHandlerTimestamp: uint64(now.UnixNano()),
        BrokerTimestamp:      0,
        Metadata: map[string]string{
            "generator": "event_generator",
            "type":      "orderbook",
        },
    }
    
    price := gen.lastPrice
    if rand.Float64() > 0.5 {
        // Bid side
        price = gen.lastBid - float64(level)*0.01
    } else {
        // Ask side
        price = gen.lastAsk + float64(level)*0.01
    }
    
    event.Payload = &marketdata.MarketEvent_OrderbookDelta{
        OrderbookDelta: &marketdata.OrderBookDelta{
            Level:     level,
            Price:     price,
            Size:      uint64(rand.Intn(5000) + 100),
            Side:      marketdata.OrderBookDelta_Side(rand.Intn(2)),
            Operation: marketdata.OrderBookDelta_UPDATE,
        },
    }
    
    return event
}

func (eg *EventGenerator) GenerateStatusUpdate(symbol string, statusType marketdata.StatusUpdate_StatusType) *marketdata.MarketEvent {
    eg.mu.Lock()
    defer eg.mu.Unlock()
    
    gen := eg.generators[symbol]
    gen.sequenceNum++
    
    now := time.Now()
    
    event := &marketdata.MarketEvent{
        EventId:              uuid.New().String(),
        Symbol:               symbol,
        ExchangeId:           gen.exchange,
        SequenceNum:          gen.sequenceNum,
        ExchangeTimestamp:    uint64(now.UnixNano()),
        FeedHandlerTimestamp: uint64(now.UnixNano()),
        BrokerTimestamp:      0,
        Metadata: map[string]string{
            "generator": "event_generator",
            "type":      "status",
        },
    }
    
    status := "ACTIVE"
    reason := "NORMAL"
    switch statusType {
    case marketdata.StatusUpdate_HALT:
        status = "HALTED"
        reason = "NEWS_PENDING"
    case marketdata.StatusUpdate_RESUME:
        status = "ACTIVE"
        reason = "RESUMED"
    case marketdata.StatusUpdate_CLOSED:
        status = "CLOSED"
        reason = "END_OF_DAY"
    case marketdata.StatusUpdate_OPEN:
        status = "OPEN"
        reason = "START_OF_DAY"
    case marketdata.StatusUpdate_FAST_MARKET:
        status = "ACTIVE"
        reason = "VOLATILITY"
    }
    
    event.Payload = &marketdata.MarketEvent_Status{
        Status: &marketdata.StatusUpdate{
            Status: status,
            Reason: reason,
            Type:   statusType,
        },
    }
    
    return event
}

func (eg *EventGenerator) GetLastPrice(symbol string) float64 {
    eg.mu.RLock()
    defer eg.mu.RUnlock()
    
    if gen, ok := eg.generators[symbol]; ok {
        return gen.lastPrice
    }
    return 0
}

func (eg *EventGenerator) GetSequenceNum(symbol string) uint64 {
    eg.mu.RLock()
    defer eg.mu.RUnlock()
    
    if gen, ok := eg.generators[symbol]; ok {
        return gen.sequenceNum
    }
    return 0
}