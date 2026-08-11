.PHONY: build clean test bench proto run-simulator run-broker run-consumer run-replay demo

# Build all components
build:
	@echo "Building Go components..."
	mkdir -p bin
	go mod download
	go build -o bin/feed-simulator ./feed-simulator
	go build -o bin/broker ./broker/cmd/broker
	go build -o bin/pricing-engine ./consumers/pricing-engine
	go build -o bin/risk-monitor ./consumers/risk-monitor
	go build -o bin/analytics-pipeline ./consumers/analytics-pipeline
	go build -o bin/replay-client ./replay
	
	@echo "Building Rust feed handler..."
	cd feed-handler && cargo build --release
	cp feed-handler/target/release/feed-handler bin/

# Generate protobuf code
proto:
	@echo "Generating protobuf code..."
	protoc --proto_path=proto --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/market_event.proto
	
	@echo "Rust protobuf code is generated automatically during Cargo builds."

# Run tests
test:
	@echo "Running Go tests..."
	go test ./... -v -race -count=1
	
	@echo "Running Rust tests..."
	cd feed-handler && cargo test -- --nocapture
	
# Run benchmarks
bench:
	@echo "Running benchmarks..."
	go test ./benchmarks/... -bench=. -benchmem -run=^$

# Clean build artifacts
clean:
	rm -rf bin/
	rm -rf broker/data/
	rm -rf feed-handler/target/
	go clean -cache -modcache -testcache

# Run components
run-simulator:
	go run ./feed-simulator

run-broker:
	go run ./broker/cmd/broker -node-id=1 -port=9090 -data-dir=./data/node1 -bootstrap

run-consumer:
	go run ./consumers/pricing-engine

run-replay:
	go run ./replay

# Initialize dependencies
deps:
	go mod tidy
	cd feed-handler && cargo fetch

# Run full demo
demo: build
	./scripts/run_demo.sh --skip-build
