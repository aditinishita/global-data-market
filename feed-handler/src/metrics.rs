use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[derive(Debug)]
pub struct MetricsRegistry {
    packets_received: AtomicU64,
    bytes_received: AtomicU64,
    events_received: AtomicU64,
    events_sent: AtomicU64,
    parse_errors: AtomicU64,
    invalid_events: AtomicU64,
    gaps_detected: AtomicU64,
    udp_errors: AtomicU64,
    producer_errors: AtomicU64,
    broker_errors: AtomicU64,
    batches_sent: AtomicUsize,
    batch_size_total: AtomicUsize,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            packets_received: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            events_received: AtomicU64::new(0),
            events_sent: AtomicU64::new(0),
            parse_errors: AtomicU64::new(0),
            invalid_events: AtomicU64::new(0),
            gaps_detected: AtomicU64::new(0),
            udp_errors: AtomicU64::new(0),
            producer_errors: AtomicU64::new(0),
            broker_errors: AtomicU64::new(0),
            batches_sent: AtomicUsize::new(0),
            batch_size_total: AtomicUsize::new(0),
        }
    }

    pub fn record_packet_received(&self, size: usize) {
        self.packets_received.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(size as u64, Ordering::Relaxed);
        self.events_received.fetch_add(1, Ordering::Relaxed); // Assuming 1 event per packet for simplicity
    }

    pub fn record_parse_error(&self) {
        self.parse_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_invalid_event(&self) {
        self.invalid_events.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_gap_detected(&self) {
        self.gaps_detected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_udp_error(&self) {
        self.udp_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_producer_error(&self) {
        self.producer_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_broker_error(&self) {
        self.broker_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_batch_sent(&self, batch_size: usize) {
        self.events_sent
            .fetch_add(batch_size as u64, Ordering::Relaxed);
        self.batches_sent.fetch_add(1, Ordering::Relaxed);
        self.batch_size_total
            .fetch_add(batch_size, Ordering::Relaxed);
    }

    pub fn get_stats(&self) -> serde_json::Value {
        let avg_batch_size = if self.batches_sent.load(Ordering::Relaxed) > 0 {
            self.batch_size_total.load(Ordering::Relaxed) as f64
                / self.batches_sent.load(Ordering::Relaxed) as f64
        } else {
            0.0
        };

        serde_json::json!({
            "packets_received": self.packets_received.load(Ordering::Relaxed),
            "bytes_received": self.bytes_received.load(Ordering::Relaxed),
            "events_received": self.events_received.load(Ordering::Relaxed),
            "events_sent": self.events_sent.load(Ordering::Relaxed),
            "parse_errors": self.parse_errors.load(Ordering::Relaxed),
            "invalid_events": self.invalid_events.load(Ordering::Relaxed),
            "gaps_detected": self.gaps_detected.load(Ordering::Relaxed),
            "udp_errors": self.udp_errors.load(Ordering::Relaxed),
            "producer_errors": self.producer_errors.load(Ordering::Relaxed),
            "broker_errors": self.broker_errors.load(Ordering::Relaxed),
            "batches_sent": self.batches_sent.load(Ordering::Relaxed),
            "avg_batch_size": avg_batch_size,
        })
    }
}

impl Clone for MetricsRegistry {
    fn clone(&self) -> Self {
        Self {
            packets_received: AtomicU64::new(self.packets_received.load(Ordering::Relaxed)),
            bytes_received: AtomicU64::new(self.bytes_received.load(Ordering::Relaxed)),
            events_received: AtomicU64::new(self.events_received.load(Ordering::Relaxed)),
            events_sent: AtomicU64::new(self.events_sent.load(Ordering::Relaxed)),
            parse_errors: AtomicU64::new(self.parse_errors.load(Ordering::Relaxed)),
            invalid_events: AtomicU64::new(self.invalid_events.load(Ordering::Relaxed)),
            gaps_detected: AtomicU64::new(self.gaps_detected.load(Ordering::Relaxed)),
            udp_errors: AtomicU64::new(self.udp_errors.load(Ordering::Relaxed)),
            producer_errors: AtomicU64::new(self.producer_errors.load(Ordering::Relaxed)),
            broker_errors: AtomicU64::new(self.broker_errors.load(Ordering::Relaxed)),
            batches_sent: AtomicUsize::new(self.batches_sent.load(Ordering::Relaxed)),
            batch_size_total: AtomicUsize::new(self.batch_size_total.load(Ordering::Relaxed)),
        }
    }
}
