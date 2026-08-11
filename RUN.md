# Running the Global Market Data Streaming Platform

## Prerequisites

- Go 1.25 or newer
- Rust and Cargo (only required for the Rust feed handler)
- Protocol Buffers compiler (`protoc`)
- Go protobuf generators (only required when regenerating protobuf files)

Install the Go protobuf generators with:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
export PATH="$(go env GOPATH)/bin:$PATH"
```

## Run the working Go pipeline

The following starts a single broker, a low-rate market-data simulator, and the
pricing consumer. Run each command from the project root in a separate terminal.

### 1. Build the Go services

```bash
mkdir -p bin
go mod download
go build -o bin/broker ./broker/cmd/broker
go build -o bin/feed-simulator ./feed-simulator
go build -o bin/pricing-engine ./consumers/pricing-engine
go build -o bin/risk-monitor ./consumers/risk-monitor
go build -o bin/analytics-pipeline ./consumers/analytics-pipeline
go build -o bin/replay-client ./replay
```

This build path uses the protobuf files already committed under `proto/` and
does not regenerate them.

### 2. Start one broker

```bash
./bin/broker \
  -node-id=1 \
  -port=9090 \
  -data-dir=./data/node1 \
  -bootstrap
```

The broker listens for gRPC requests on `localhost:9090`. Events are persisted
under `./data/node1`.

### 3. Start the simulator

```bash
./bin/feed-simulator \
  -brokers=localhost:9090 \
  -symbols=AAPL,MSFT \
  -exchanges=NYSE,NASDAQ \
  -rate=5
```

`rate` is applied to every configured symbol. Start with a small value because
the simulator logs every published event.

### 4. Start a consumer

```bash
./bin/pricing-engine \
  -brokers=localhost:9090 \
  -symbols=AAPL,MSFT
```

Optional consumers can be started in additional terminals:

```bash
./bin/risk-monitor -brokers=localhost:9090
./bin/analytics-pipeline -brokers=localhost:9090
```

Stop each process with `Ctrl+C`.

## Run directly with Go

Building binaries is optional. The same basic pipeline can be started with:

```bash
go run ./broker/cmd/broker -node-id=1 -port=9090 -data-dir=./data/node1 -bootstrap
```

```bash
go run ./feed-simulator -brokers=localhost:9090 -symbols=AAPL -rate=5
```

```bash
go run ./consumers/pricing-engine -brokers=localhost:9090 -symbols=AAPL
```

## Regenerate protobuf code

After installing both Go protobuf generators, run:

```bash
make proto
```

Regeneration is unnecessary unless `proto/market_event.proto` has changed.

## One-command demo

Build and start the verified single-node demo with:

```bash
make demo
```

The script stores its runtime data and logs in a temporary directory and prints
that directory when it starts. Press `Ctrl+C` to stop all components.

## Run tests

```bash
make test
```

This runs the Go suite with the race detector and the Rust unit tests.

## Current scope

- The simulator publishes directly to the broker; it does not send UDP packets
  through the Rust feed handler.
- Multi-node membership and replication are placeholders. Partitions use node 1
  as leader, so `make demo` intentionally runs one broker.
- The replay RPC is declared in protobuf but is not registered by the broker.

The replay client currently uses the broker's consumer/fetch API. The declared
streaming replay RPC is reserved for a future dedicated replay service.
