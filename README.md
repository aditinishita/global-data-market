# Global Market Data Streaming Platform

A low-latency market-data streaming prototype built with Go, Rust, gRPC, and
Protocol Buffers. It simulates exchange events, partitions them by symbol,
persists them in a write-ahead log (WAL), and makes them available to pricing,
risk, analytics, and replay consumers.

The repository provides a working single-node system and a foundation for a
future replicated broker cluster. It is intended for learning, experimentation,
performance testing, and demonstrating the core mechanics behind systems such
as exchange feed handlers and distributed event logs.

## Why this project exists

Market-data systems must handle a continuous stream of trades, quotes, order
book changes, and exchange status updates. Downstream applications need the
same ordered data for different purposes:

- Pricing engines maintain the latest market price.
- Risk systems track positions, exposure, P&L, and limits.
- Analytics pipelines calculate indicators such as VWAP and volatility.
- Replay tools reproduce previously stored events for debugging and testing.

This project puts those concerns into separate components connected through a
shared protobuf contract and a persistent broker API.

## Architecture

```text
                              optional UDP path
                         +-------------------------+
                         |                         v
+----------------+       |                +------------------+
| Feed simulator |-------+--------------->| Rust feed handler|
+-------+--------+   direct gRPC           +---------+--------+
        |                                          gRPC
        v                                            |
+-------+----------------------------------------------------+
|                     Go broker                              |
|  Producer API -> symbol partition -> WAL -> Consumer API  |
+-------+----------------------+----------------------+-------+
        |                      |                      |
        v                      v                      v
+---------------+      +---------------+      +---------------+
| Pricing engine|      | Risk monitor  |      | Analytics     |
+---------------+      +---------------+      +---------------+
        |
        +---------------- historical fetch/replay client
```

The included demo uses the direct gRPC path from the simulator to one broker.
The Rust feed handler is independently buildable and accepts length-prefixed
protobuf events over UDP before batching them to the broker.

## Components

### Feed simulator

The Go simulator generates synthetic trade events using a random-walk price.
Each symbol has an event generator and maps consistently to one of 64
partitions.

Important flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-brokers` | `localhost:9090` | Comma-separated broker addresses |
| `-symbols` | Common US symbols | Symbols to generate |
| `-exchanges` | `NYSE,NASDAQ,CME` | Source exchanges |
| `-rate` | `5` | Events per second for each symbol |

### Rust feed handler

The feed handler represents the exchange-ingestion edge. It:

- Receives length-prefixed protobuf messages over UDP.
- Validates required event fields and payload values.
- Detects missing or out-of-order per-symbol sequence numbers.
- Normalizes symbols, exchange names, timestamps, and prices.
- Groups events by partition and batches them to the broker over gRPC.
- Reports ingestion and producer metrics in its logs.

The UDP wire format is repeated records of:

```text
[4-byte big-endian payload length][protobuf MarketEvent payload]
```

### Broker

The Go broker exposes gRPC producer and consumer services. It creates
partitions on demand and persists each partition independently.

For a symbol `S`, the partition is calculated as:

```text
hash = hash * 31 + Unicode code point
partition = hash % 64
```

This guarantees that a symbol maps to the same partition in every component.
For example, `AAPL` maps to partition `28`.

Broker flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-node-id` | `1` | Numeric broker identifier |
| `-port` | `9090` | gRPC listening port |
| `-data-dir` | `./data` | WAL storage directory |
| `-bootstrap` | `false` | Start a new cluster definition |
| `-join` | empty | Address of a bootstrap node |

### Write-ahead log

Every partition is stored under:

```text
<data-dir>/<topic>/<partition>/00000000000000000000.wal
```

Each WAL record contains sequence/offset information, timestamps, payload
length, CRC32 checksum, and the serialized protobuf event. An in-memory offset
index is rebuilt when a WAL opens, making reads direct instead of repeatedly
scanning the complete file.

Offsets are zero-based and use half-open ranges. A fetch of `[10, 20)` returns
offsets 10 through 19, and the response's `last_offset` is the next offset the
consumer should request.

### Pricing engine

The pricing engine consumes selected partitions and maintains the latest price
per symbol. Trades use their execution price; quotes use the bid/ask midpoint.

### Risk monitor

The risk consumer processes market events against its in-memory positions and
reports exposure, P&L, risk-limit alerts, and value-at-risk calculations.

### Analytics pipeline

The analytics consumer maintains per-symbol rolling calculations including
VWAP, volatility, moving averages, trade volume, and event counts.

### Replay client

The replay client reads an offset interval through the broker's consumer API.
It can reproduce data with a small processing delay or in accelerated mode.

```bash
./bin/replay-client \
  -brokers=localhost:9090 \
  -topic=market-data \
  -symbol=AAPL \
  -from-offset=0 \
  -to-offset=1000 \
  -accelerate
```

## Market-event model

All services share [proto/market_event.proto](proto/market_event.proto). A
`MarketEvent` contains:

| Field | Purpose |
| --- | --- |
| `event_id` | Globally identifiable event ID |
| `symbol` | Instrument symbol such as `AAPL` |
| `exchange_id` | Originating exchange |
| `sequence_num` | Exchange/feed ordering sequence |
| `exchange_timestamp` | Source timestamp in nanoseconds |
| `feed_handler_timestamp` | Ingestion timestamp |
| `broker_timestamp` | Persistence timestamp |
| `payload` | Trade, quote, order-book delta, or status update |
| `metadata` | Extensible string key/value attributes |

Example logical trade event:

```json
{
  "event_id": "1b0c5db4-50a0-49a4-8db8-d754e78c1488",
  "symbol": "AAPL",
  "exchange_id": "NASDAQ",
  "sequence_num": 42,
  "exchange_timestamp": 1786471512000000000,
  "trade": {
    "price": 214.35,
    "quantity": 500,
    "trade_id": "trade-42",
    "side": "BUY",
    "condition": "REGULAR"
  },
  "metadata": {
    "generator": "simulator"
  }
}
```

The actual network and disk representation is protobuf binary, not JSON.

## Requirements

- Go 1.25 or newer
- Rust toolchain with Cargo
- GNU Make
- `protoc` and Go protobuf plugins only when changing the protobuf schema

Install protobuf generators when needed:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
export PATH="$(go env GOPATH)/bin:$PATH"
```

## Quick start

Clone and enter the repository, then run:

```bash
make demo
```

This command:

1. Builds all Go binaries and the release-mode Rust feed handler.
2. Creates an isolated temporary runtime directory.
3. Starts one broker on port `9090`.
4. Starts the simulator for `AAPL` and `MSFT`.
5. Starts the pricing engine.
6. Prints the location of all logs and persisted demo data.

Press `Ctrl+C` to stop every demo process.

## Manual example

Build everything once:

```bash
make build
```

Open three terminals in the repository.

Terminal 1 — broker:

```bash
./bin/broker -node-id=1 -port=9090 -data-dir=./data/node1 -bootstrap
```

Terminal 2 — simulator:

```bash
./bin/feed-simulator \
  -brokers=localhost:9090 \
  -symbols=AAPL,MSFT \
  -exchanges=NASDAQ,NYSE \
  -rate=5
```

Terminal 3 — pricing consumer:

```bash
./bin/pricing-engine -brokers=localhost:9090 -symbols=AAPL,MSFT
```

Expected simulator output resembles:

```text
Published AAPL: BUY 500 @ $214.35 (part 28) [offsets: 0-0]
```

Expected pricing output resembles:

```text
[AAPL] TRADE: $214.35
```

More operational commands are documented in [RUN.md](RUN.md).

## Testing and benchmarks

Run all Go tests with the race detector and all Rust unit tests:

```bash
make test
```

The suite covers WAL append/read behavior, offset ordering, persistence and
recovery, failure scenarios, deterministic replay, property-based checks,
concurrent writes, simulated replica consistency, normalization, validation,
and gap detection.

Run benchmarks with:

```bash
make bench
```

## Build commands

| Command | Purpose |
| --- | --- |
| `make deps` | Resolve Go modules and fetch Rust crates |
| `make build` | Build every executable into `bin/` |
| `make demo` | Build and run the single-node demonstration |
| `make test` | Run Go race tests and Rust tests |
| `make bench` | Run Go broker and replay benchmarks |
| `make proto` | Regenerate Go protobuf bindings |
| `make clean` | Remove build artifacts and caches |

## Repository structure

```text
.
├── broker/
│   ├── api/                 gRPC produce and fetch handlers
│   ├── cluster/             cluster-node abstraction
│   ├── cmd/broker/          broker executable
│   ├── partition/           partition manager and log
│   └── wal/                 persistent write-ahead log
├── consumers/
│   ├── analytics-pipeline/  streaming analytics
│   ├── pricing-engine/      latest-price calculation
│   └── risk-monitor/        exposure and risk calculations
├── feed-handler/            Rust UDP ingestion and normalization
├── feed-simulator/          synthetic Go market-data producer
├── proto/                   shared protobuf schema and Go bindings
├── replay/                  historical fetch/replay client
├── benchmarks/              Go benchmark workloads
├── tests/                   integration, property, stress, and failure tests
├── scripts/                 demo, test, and benchmark helpers
├── Makefile                 common development commands
└── RUN.md                   concise run instructions
```

## Reliability and current scope

The verified configuration is one broker. The cluster package currently models
membership, but does not implement distributed consensus, leader election, or
network replication. Replica metadata and high-watermark behavior should not be
interpreted as production replication guarantees.

Additional boundaries:

- Consumer offsets are held in consumer memory; there is no durable group
  coordinator yet.
- WAL files use one segment per partition; automatic segment rolling and
  retention policies are future work.
- The simulator's demo path publishes directly by gRPC rather than through UDP.
- The protobuf schema reserves a streaming `ReplayService`, while the current
  replay executable uses the supported consumer/fetch API.
- Authentication, authorization, TLS, schema evolution policy, and operational
  dashboards are outside the current prototype.

## Troubleshooting

### Port 9090 is already in use

Stop the existing process or use another broker port and pass the same address
to producers and consumers.

```bash
./bin/broker -node-id=1 -port=19090 -data-dir=./data/node1 -bootstrap
./bin/feed-simulator -brokers=localhost:19090 -symbols=AAPL -rate=5
```

### `protoc-gen-go` is not found

Install the generators shown under Requirements and ensure the Go binary
directory is in `PATH`. Normal `make build` does not regenerate protobuf files;
this is only required for `make proto`.

### A consumer has no data

Confirm that the broker is running, the simulator is connected to the same
address, and the consumer requests a symbol produced by the simulator.

### Start with clean runtime data

Stop the broker first, then remove only the desired local runtime directory:

```bash
rm -rf ./data/node1
```

Do not delete data while a broker is running.

## Suggested next improvements

1. Add real replication and consensus-based leader election.
2. Add durable consumer-group offset commits.
3. Add WAL segment rolling, retention, and compaction.
4. Connect the simulator's UDP output directly to the Rust handler demo path.
5. Implement and register the dedicated streaming replay service.
6. Add TLS, authentication, observability endpoints, and deployment manifests.

## License

No license file is currently included. Add a license before distributing or
accepting external contributions.
