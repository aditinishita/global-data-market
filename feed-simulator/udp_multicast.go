package main

import (
    "encoding/binary"
    "fmt"
    "net"
    "sync"
    "time"
    
    "market-data-platform/proto"
    "google.golang.org/protobuf/proto"
)

type UDPFeedReceiver struct {
    conn        *net.UDPConn
    multicastAddr *net.UDPAddr
    handlers    []func(*marketdata.MarketEvent)
    mu          sync.RWMutex
    running     bool
    stats       ReceiverStats
}

type ReceiverStats struct {
    PacketsReceived uint64
    EventsReceived  uint64
    BytesReceived   uint64
    LastPacketTime  time.Time
    Errors          uint64
}

func NewUDPFeedReceiver(address string, port int) (*UDPFeedReceiver, error) {
    addr := fmt.Sprintf("%s:%d", address, port)
    udpAddr, err := net.ResolveUDPAddr("udp", addr)
    if err != nil {
        return nil, fmt.Errorf("failed to resolve address: %v", err)
    }
    
    conn, err := net.ListenMulticastUDP("udp", nil, udpAddr)
    if err != nil {
        return nil, fmt.Errorf("failed to listen multicast: %v", err)
    }
    
    conn.SetReadBuffer(1024 * 1024) // 1MB buffer
    
    return &UDPFeedReceiver{
        conn:           conn,
        multicastAddr:  udpAddr,
        handlers:       make([]func(*marketdata.MarketEvent), 0),
    }, nil
}

func (r *UDPFeedReceiver) Start() error {
    r.mu.Lock()
    r.running = true
    r.mu.Unlock()
    
    go r.receiveLoop()
    return nil
}

func (r *UDPFeedReceiver) receiveLoop() {
    buffer := make([]byte, 65535)
    
    for {
        r.mu.RLock()
        if !r.running {
            r.mu.RUnlock()
            return
        }
        r.mu.RUnlock()
        
        n, _, err := r.conn.ReadFromUDP(buffer)
        if err != nil {
            r.mu.Lock()
            r.stats.Errors++
            r.mu.Unlock()
            continue
        }
        
        r.mu.Lock()
        r.stats.PacketsReceived++
        r.stats.BytesReceived += uint64(n)
        r.stats.LastPacketTime = time.Now()
        r.mu.Unlock()
        
        // Parse packet (could contain multiple events)
        offset := 0
        for offset < n {
            if offset+4 > n {
                break
            }
            
            // Read event length
            eventLen := binary.BigEndian.Uint32(buffer[offset:offset+4])
            offset += 4
            
            if offset+int(eventLen) > n {
                break
            }
            
            // Parse event
            event := &marketdata.MarketEvent{}
            if err := proto.Unmarshal(buffer[offset:offset+int(eventLen)], event); err != nil {
                r.mu.Lock()
                r.stats.Errors++
                r.mu.Unlock()
                offset += int(eventLen)
                continue
            }
            
            offset += int(eventLen)
            
            r.mu.Lock()
            r.stats.EventsReceived++
            handlers := make([]func(*marketdata.MarketEvent), len(r.handlers))
            copy(handlers, r.handlers)
            r.mu.Unlock()
            
            // Call handlers
            for _, handler := range handlers {
                handler(event)
            }
        }
    }
}

func (r *UDPFeedReceiver) Stop() error {
    r.mu.Lock()
    r.running = false
    r.mu.Unlock()
    
    return r.conn.Close()
}

func (r *UDPFeedReceiver) RegisterHandler(handler func(*marketdata.MarketEvent)) {
    r.mu.Lock()
    defer r.mu.Unlock()
    r.handlers = append(r.handlers, handler)
}

func (r *UDPFeedReceiver) GetStats() ReceiverStats {
    r.mu.RLock()
    defer r.mu.RUnlock()
    return r.stats
}