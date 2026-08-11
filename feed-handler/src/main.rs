mod gap_detector;
mod metrics;
mod normalizer;
mod producer_client;
mod validator;

use clap::Parser;
use prost::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{error, info, warn};
use tracing_subscriber;

use gap_detector::GapDetector;
use metrics::MetricsRegistry;
use normalizer::EventNormalizer;
use producer_client::ProducerClient;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "0.0.0.0:9000")]
    listen_addr: String,

    #[arg(short, long, default_value = "localhost:9090")]
    broker_addr: String,

    #[arg(short, long, default_value_t = 10000)]
    batch_size: usize,

    #[arg(short, long, default_value_t = 100)]
    batch_timeout_ms: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_target(true)
        .with_thread_ids(true)
        .with_file(true)
        .with_line_number(true)
        .init();

    let args = Args::parse();

    info!("Starting Feed Handler");
    info!("Listen address: {}", args.listen_addr);
    info!("Broker address: {}", args.broker_addr);

    // Initialize components
    let metrics = Arc::new(MetricsRegistry::new());
    let metrics_reporter = metrics.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
        loop {
            interval.tick().await;
            info!("metrics={}", metrics_reporter.get_stats());
        }
    });
    let gap_detector = Arc::new(RwLock::new(GapDetector::new(10000)));
    let normalizer = Arc::new(EventNormalizer::new());
    let producer = Arc::new(ProducerClient::new(
        args.broker_addr,
        args.batch_size,
        args.batch_timeout_ms,
        metrics.clone(),
    ));

    // Start UDP receiver
    let udp_addr: SocketAddr = args.listen_addr.parse()?;
    let udp_socket = tokio::net::UdpSocket::bind(udp_addr).await?;
    info!("UDP receiver listening on {}", udp_addr);

    // Start processing loop
    let mut buf = vec![0u8; 65535];

    loop {
        match udp_socket.recv_from(&mut buf).await {
            Ok((size, src)) => {
                metrics.record_packet_received(size);

                // Parse packet
                let events = match parse_packet(&buf[..size]) {
                    Ok(events) => events,
                    Err(e) => {
                        error!("Failed to parse packet from {}: {}", src, e);
                        metrics.record_parse_error();
                        continue;
                    }
                };

                // Process each event
                for mut event in events {
                    // Add feed handler timestamp
                    event.feed_handler_timestamp =
                        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64;

                    // Validate event
                    if let Err(e) = validator::validate_event(&event) {
                        warn!("Invalid event: {}", e);
                        metrics.record_invalid_event();
                        continue;
                    }

                    // Check for gaps
                    let symbol = event.symbol.clone();
                    let seq_num = event.sequence_num;

                    let gap_detector = gap_detector.write().await;
                    if let Some(gap) = gap_detector.check_gap(&symbol, seq_num) {
                        warn!(
                            "Detected gap for {}: expected {}, received {}, missing {:?}",
                            gap.symbol, gap.expected, gap.received, gap.missing
                        );
                        metrics.record_gap_detected();
                        // Trigger gap fill request
                    }

                    // Normalize event
                    normalizer.normalize(&mut event);

                    // Send to producer
                    if let Err(e) = producer.send_event(event).await {
                        error!("Failed to send event to producer: {}", e);
                        metrics.record_producer_error();
                    }
                }
            }
            Err(e) => {
                error!("UDP receive error: {}", e);
                metrics.record_udp_error();
            }
        }
    }
}

fn parse_packet(data: &[u8]) -> Result<Vec<market_event::MarketEvent>, Box<dyn std::error::Error>> {
    let mut events = Vec::new();
    let mut offset = 0;

    while offset + 4 <= data.len() {
        // Read event length
        let len = u32::from_be_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]) as usize;
        offset += 4;

        if offset + len > data.len() {
            return Err("Incomplete packet".into());
        }

        // Parse event
        let event = market_event::MarketEvent::decode(&data[offset..offset + len])?;
        events.push(event);
        offset += len;
    }

    Ok(events)
}

pub mod market_event {
    include!(concat!(env!("OUT_DIR"), "/marketdata.rs"));
}
