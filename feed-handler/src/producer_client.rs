use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{self, Sender};
use tokio::time;
use tonic::transport::Channel;
use tracing::{debug, error};

use crate::market_event;
use crate::metrics::MetricsRegistry;

pub struct ProducerClient {
    broker_addr: String,
    batch_size: usize,
    batch_timeout_ms: u64,
    event_tx: Sender<market_event::MarketEvent>,
    metrics: Arc<MetricsRegistry>,
}

impl ProducerClient {
    pub fn new(
        broker_addr: String,
        batch_size: usize,
        batch_timeout_ms: u64,
        metrics: Arc<MetricsRegistry>,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<market_event::MarketEvent>(10000);

        let client = Self {
            broker_addr,
            batch_size,
            batch_timeout_ms,
            event_tx: tx,
            metrics,
        };

        // Start batching and sending loop
        tokio::spawn(client.clone().run_batcher(rx));

        client
    }

    pub async fn send_event(
        &self,
        event: market_event::MarketEvent,
    ) -> Result<(), mpsc::error::SendError<market_event::MarketEvent>> {
        self.event_tx.send(event).await
    }

    async fn run_batcher(self, mut rx: mpsc::Receiver<market_event::MarketEvent>) {
        let mut batch = Vec::with_capacity(self.batch_size);
        let mut timer = time::interval(Duration::from_millis(self.batch_timeout_ms));

        loop {
            tokio::select! {
                Some(event) = rx.recv() => {
                    batch.push(event);

                    if batch.len() >= self.batch_size {
                        self.send_batch(&mut batch).await;
                    }
                }
                _ = timer.tick() => {
                    if !batch.is_empty() {
                        self.send_batch(&mut batch).await;
                    }
                }
            }
        }
    }

    async fn send_batch(&self, batch: &mut Vec<market_event::MarketEvent>) {
        if batch.is_empty() {
            return;
        }

        // Group events by partition
        let mut partitioned: std::collections::HashMap<u32, Vec<market_event::MarketEvent>> =
            std::collections::HashMap::new();

        for event in batch.drain(..) {
            let partition = self.get_partition_for_symbol(&event.symbol);
            partitioned
                .entry(partition)
                .or_insert_with(Vec::new)
                .push(event);
        }

        // Send each partition's batch
        for (partition, events) in partitioned {
            if let Err(e) = self.send_to_broker(partition, events).await {
                error!("Failed to send batch to broker: {}", e);
                self.metrics.record_broker_error();
            }
        }
    }

    async fn send_to_broker(
        &self,
        partition: u32,
        events: Vec<market_event::MarketEvent>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event_count = events.len();
        // Create gRPC client
        let channel = Channel::from_shared(format!("http://{}", self.broker_addr))?
            .connect()
            .await?;

        let mut client = market_event::producer_service_client::ProducerServiceClient::new(channel);

        let request = tonic::Request::new(market_event::ProduceRequest {
            topic: "market-data".to_string(),
            partition,
            events,
            producer_id: "feed-handler-1".to_string(),
            sequence: 0, // Feed handler doesn't track producer sequence
        });

        let response = client.produce(request).await?;
        let produce_response = response.into_inner();

        if produce_response.error != 0 {
            return Err(format!("Broker error: {}", produce_response.error).into());
        }

        debug!(
            "Sent batch to partition {}: offsets {}-{}",
            partition, produce_response.base_offset, produce_response.last_offset
        );

        self.metrics.record_batch_sent(event_count);

        Ok(())
    }

    fn get_partition_for_symbol(&self, symbol: &str) -> u32 {
        // Simple hash-based partitioning
        let mut hash: u32 = 0;
        for c in symbol.chars() {
            hash = hash.wrapping_mul(31).wrapping_add(c as u32);
        }
        hash % 64 // 64 partitions
    }
}

impl Clone for ProducerClient {
    fn clone(&self) -> Self {
        Self {
            broker_addr: self.broker_addr.clone(),
            batch_size: self.batch_size,
            batch_timeout_ms: self.batch_timeout_ms,
            event_tx: self.event_tx.clone(),
            metrics: self.metrics.clone(),
        }
    }
}
