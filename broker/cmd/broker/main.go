package main

import (
    "flag"
    "fmt"
    "log"
    "net"
    "os"
    "os/signal"
    "syscall"
    
    "market-data-platform/broker/api"
    "market-data-platform/broker/cluster"
    "market-data-platform/broker/partition"
    "market-data-platform/proto"
    
    "google.golang.org/grpc"
    "google.golang.org/grpc/reflection"
    "go.uber.org/zap"
)


func main() {
    var (
        nodeID      = flag.Int("node-id", 1, "Node ID")
        port        = flag.Int("port", 9090, "gRPC port")
        dataDir     = flag.String("data-dir", "./data", "Data directory")
        joinAddr    = flag.String("join", "", "Address of node to join")
        bootstrap   = flag.Bool("bootstrap", false, "Bootstrap cluster")
    )
    flag.Parse()
    
    // Initialize logger
    logger, err := zap.NewProduction()
    if err != nil {
        log.Fatalf("Failed to create logger: %v", err)
    }
    defer logger.Sync()
    
    sugar := logger.Sugar()
    
    // Create data directory
    if err := os.MkdirAll(*dataDir, 0755); err != nil {
        sugar.Fatalf("Failed to create data directory: %v", err)
    }
    
    // Create partition manager
    partitionManager, err := partition.NewManager(*dataDir, sugar)
    if err != nil {
        sugar.Fatalf("Failed to create partition manager: %v", err)
    }
    
    // LOAD EXISTING PARTITIONS FROM DISK
    sugar.Info("🔄 Loading partitions from disk...")
    if err := partitionManager.LoadPartitionsFromDisk(); err != nil {
        sugar.Warnf("⚠️ Failed to load partitions from disk: %v", err)
    } else {
        sugar.Info("✅ Partitions loaded successfully")
    }
    
    // Create cluster node
    node := cluster.NewNode(*nodeID, *port, partitionManager, sugar)
    
    // Join cluster if specified
    if *joinAddr != "" {
        if err := node.Join(*joinAddr); err != nil {
            sugar.Fatalf("Failed to join cluster: %v", err)
        }
    } else if *bootstrap {
        if err := node.Bootstrap(); err != nil {
            sugar.Fatalf("Failed to bootstrap cluster: %v", err)
        }
    }
    
    // Create gRPC server
    lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
    if err != nil {
        sugar.Fatalf("Failed to listen: %v", err)
    }
    
    grpcServer := grpc.NewServer(
        grpc.MaxRecvMsgSize(100*1024*1024),
        grpc.MaxSendMsgSize(100*1024*1024),
    )
    
    // Register services
    producerService := api.NewProducerService(partitionManager, node, sugar)
    consumerService := api.NewConsumerService(partitionManager, node, sugar)
    
    marketdata.RegisterProducerServiceServer(grpcServer, producerService)
    marketdata.RegisterConsumerServiceServer(grpcServer, consumerService)
    
    // Register reflection for debugging
    reflection.Register(grpcServer)
    
    // Start server
    go func() {
        sugar.Infof("🚀 Broker node %d starting on port %d", *nodeID, *port)
        if err := grpcServer.Serve(lis); err != nil {
            sugar.Fatalf("Failed to serve: %v", err)
        }
    }()
    
    // Wait for shutdown signal
    quit := make(chan os.Signal, 1)
    signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
    <-quit
    
    sugar.Info("🛑 Shutting down...")
    
    // Graceful shutdown
    grpcServer.GracefulStop()
    node.Leave()
    partitionManager.Close()
    
    sugar.Info("✅ Shutdown complete")
}