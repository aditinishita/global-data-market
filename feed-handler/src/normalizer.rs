use chrono::Utc;
use market_event::market_event::Payload;
use tracing::debug;

use crate::market_event;

pub struct EventNormalizer {
    // Could add symbol mappings, exchange configurations, etc.
}

impl EventNormalizer {
    pub fn new() -> Self {
        Self {}
    }

    pub fn normalize(&self, event: &mut market_event::MarketEvent) {
        // Ensure timestamps are in nanoseconds
        self.normalize_timestamps(event);

        // Normalize symbol format (uppercase, remove spaces)
        event.symbol = event.symbol.to_uppercase().replace(" ", "");

        // Normalize exchange ID
        event.exchange_id = self.normalize_exchange_id(&event.exchange_id);

        // Validate and normalize payload
        if let Some(payload) = &mut event.payload {
            self.normalize_payload(payload);
        }

        debug!(
            "Normalized event: {}:{} seq={}",
            event.symbol, event.exchange_id, event.sequence_num
        );
    }

    fn normalize_timestamps(&self, event: &mut market_event::MarketEvent) {
        // Ensure all timestamps are in nanoseconds
        // If they're in milliseconds or seconds, convert them

        let now = Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64;

        // Check if timestamp is in seconds (typical Unix timestamp)
        if event.exchange_timestamp < 10000000000 {
            // Probably seconds, convert to nanoseconds
            event.exchange_timestamp *= 1_000_000_000;
        } else if event.exchange_timestamp < 10000000000000 {
            // Probably milliseconds, convert to nanoseconds
            event.exchange_timestamp *= 1_000_000;
        }

        // If feed handler timestamp is 0, set it
        if event.feed_handler_timestamp == 0 {
            event.feed_handler_timestamp = now;
        }
    }

    fn normalize_exchange_id(&self, exchange_id: &str) -> String {
        // Common exchange ID normalizations
        match exchange_id.to_uppercase().as_str() {
            "NEW YORK STOCK EXCHANGE" | "NYSE" | "NYX" => "NYSE".to_string(),
            "NASDAQ" | "NASD" | "NASDAQ OMX" => "NASDAQ".to_string(),
            "CHICAGO MERCANTILE EXCHANGE" | "CME" => "CME".to_string(),
            "INTERCONTINENTAL EXCHANGE" | "ICE" => "ICE".to_string(),
            "LONDON STOCK EXCHANGE" | "LSE" => "LSE".to_string(),
            "TOKYO STOCK EXCHANGE" | "TSE" => "TSE".to_string(),
            _ => exchange_id.to_uppercase(),
        }
    }

    fn normalize_payload(&self, payload: &mut Payload) {
        match payload {
            Payload::Trade(trade) => {
                // Round prices to appropriate decimal places
                trade.price = (trade.price * 10000.0).round() / 10000.0;

                // Normalize trade side
                // Already an enum, but could map string values
            }
            Payload::Quote(quote) => {
                // Ensure bid <= ask
                if quote.bid_price > quote.ask_price {
                    std::mem::swap(&mut quote.bid_price, &mut quote.ask_price);
                    std::mem::swap(&mut quote.bid_size, &mut quote.ask_size);
                }

                // Round prices
                quote.bid_price = (quote.bid_price * 10000.0).round() / 10000.0;
                quote.ask_price = (quote.ask_price * 10000.0).round() / 10000.0;
            }
            Payload::OrderbookDelta(delta) => {
                delta.price = (delta.price * 10000.0).round() / 10000.0;
            }
            Payload::Status(_) => {
                // No normalization needed
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_event::QuoteUpdate;

    #[test]
    fn test_symbol_normalization() {
        let normalizer = EventNormalizer::new();
        let mut event = market_event::MarketEvent {
            symbol: " aapl ".to_string(),
            exchange_id: "NYSE".to_string(),
            sequence_num: 1,
            exchange_timestamp: 0,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test".to_string(),
            payload: None,
            metadata: std::collections::HashMap::new(),
        };

        normalizer.normalize(&mut event);
        assert_eq!(event.symbol, "AAPL");
    }

    #[test]
    fn test_exchange_normalization() {
        let normalizer = EventNormalizer::new();
        let mut event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "new york stock exchange".to_string(),
            sequence_num: 1,
            exchange_timestamp: 0,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test".to_string(),
            payload: None,
            metadata: std::collections::HashMap::new(),
        };

        normalizer.normalize(&mut event);
        assert_eq!(event.exchange_id, "NYSE");
    }

    #[test]
    fn test_timestamp_normalization() {
        let normalizer = EventNormalizer::new();
        let mut event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NYSE".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000, // seconds
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test".to_string(),
            payload: None,
            metadata: std::collections::HashMap::new(),
        };

        normalizer.normalize(&mut event);
        assert_eq!(event.exchange_timestamp, 1700000000000000000);
    }

    #[test]
    fn test_quote_normalization() {
        let normalizer = EventNormalizer::new();
        let mut event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NYSE".to_string(),
            sequence_num: 1,
            exchange_timestamp: 0,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test".to_string(),
            payload: Some(Payload::Quote(QuoteUpdate {
                bid_price: 150.05,
                ask_price: 150.03, // Invalid (bid > ask)
                bid_size: 1000,
                ask_size: 500,
                quote_id: "test".to_string(),
                r#type: 0,
            })),
            metadata: std::collections::HashMap::new(),
        };

        normalizer.normalize(&mut event);

        if let Some(Payload::Quote(quote)) = &event.payload {
            assert!(quote.bid_price <= quote.ask_price);
            assert_eq!(quote.bid_price, 150.03);
            assert_eq!(quote.ask_price, 150.05);
        } else {
            panic!("Expected quote payload");
        }
    }
}
