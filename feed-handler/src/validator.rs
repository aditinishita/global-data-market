use crate::market_event::{self, market_event::Payload};
use thiserror::Error;

#[derive(Error, Debug, PartialEq)]
pub enum ValidationError {
    #[error("Empty symbol")]
    EmptySymbol,

    #[error("Empty exchange ID")]
    EmptyExchangeId,

    #[error("Invalid sequence number: {0}")]
    InvalidSequenceNumber(u64),

    #[error("Invalid timestamp: {0}")]
    InvalidTimestamp(u64),

    #[error("Invalid price: {0}")]
    InvalidPrice(f64),

    #[error("Invalid quantity: {0}")]
    InvalidQuantity(u64),

    #[error("Missing payload")]
    MissingPayload,

    #[error("Invalid event ID")]
    InvalidEventId,
}

pub fn validate_event(event: &market_event::MarketEvent) -> Result<(), ValidationError> {
    // Validate required fields
    if event.symbol.is_empty() {
        return Err(ValidationError::EmptySymbol);
    }

    if event.exchange_id.is_empty() {
        return Err(ValidationError::EmptyExchangeId);
    }

    if event.sequence_num == 0 {
        return Err(ValidationError::InvalidSequenceNumber(event.sequence_num));
    }

    if event.exchange_timestamp == 0 {
        return Err(ValidationError::InvalidTimestamp(event.exchange_timestamp));
    }

    if event.event_id.is_empty() {
        return Err(ValidationError::InvalidEventId);
    }

    // Validate payload
    match &event.payload {
        Some(Payload::Trade(trade)) => {
            validate_trade(trade)?;
        }
        Some(Payload::Quote(quote)) => {
            validate_quote(quote)?;
        }
        Some(Payload::OrderbookDelta(delta)) => {
            validate_orderbook_delta(delta)?;
        }
        Some(Payload::Status(status)) => {
            validate_status(status)?;
        }
        None => {
            return Err(ValidationError::MissingPayload);
        }
    }

    Ok(())
}

fn validate_trade(trade: &market_event::Trade) -> Result<(), ValidationError> {
    if trade.price <= 0.0 {
        return Err(ValidationError::InvalidPrice(trade.price));
    }

    if trade.quantity == 0 {
        return Err(ValidationError::InvalidQuantity(trade.quantity));
    }

    if trade.trade_id.is_empty() {
        return Err(ValidationError::InvalidEventId);
    }

    Ok(())
}

fn validate_quote(quote: &market_event::QuoteUpdate) -> Result<(), ValidationError> {
    if quote.bid_price <= 0.0 || quote.ask_price <= 0.0 {
        return Err(ValidationError::InvalidPrice(quote.bid_price));
    }

    if quote.bid_price > quote.ask_price {
        return Err(ValidationError::InvalidPrice(quote.bid_price));
    }

    if quote.bid_size == 0 || quote.ask_size == 0 {
        return Err(ValidationError::InvalidQuantity(quote.bid_size));
    }

    if quote.quote_id.is_empty() {
        return Err(ValidationError::InvalidEventId);
    }

    Ok(())
}

fn validate_orderbook_delta(delta: &market_event::OrderBookDelta) -> Result<(), ValidationError> {
    if delta.price <= 0.0 {
        return Err(ValidationError::InvalidPrice(delta.price));
    }

    if delta.size == 0 {
        return Err(ValidationError::InvalidQuantity(delta.size));
    }

    if delta.level == 0 {
        return Err(ValidationError::InvalidSequenceNumber(delta.level as u64));
    }

    Ok(())
}

fn validate_status(_status: &market_event::StatusUpdate) -> Result<(), ValidationError> {
    // Status updates have no required numeric fields
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_event::{QuoteUpdate, Trade};

    #[test]
    fn test_valid_trade() {
        let event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NASDAQ".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000000000000,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test123".to_string(),
            payload: Some(Payload::Trade(Trade {
                price: 150.25,
                quantity: 100,
                trade_id: "trade123".to_string(),
                side: 0,
                condition: 0,
            })),
            metadata: std::collections::HashMap::new(),
        };

        assert!(validate_event(&event).is_ok());
    }

    #[test]
    fn test_invalid_trade_price() {
        let event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NASDAQ".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000000000000,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test123".to_string(),
            payload: Some(Payload::Trade(Trade {
                price: -10.0,
                quantity: 100,
                trade_id: "trade123".to_string(),
                side: 0,
                condition: 0,
            })),
            metadata: std::collections::HashMap::new(),
        };

        assert_eq!(
            validate_event(&event),
            Err(ValidationError::InvalidPrice(-10.0))
        );
    }

    #[test]
    fn test_invalid_quote_prices() {
        let event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NASDAQ".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000000000000,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test123".to_string(),
            payload: Some(Payload::Quote(QuoteUpdate {
                bid_price: 151.0,
                ask_price: 150.0, // Invalid (bid > ask)
                bid_size: 1000,
                ask_size: 500,
                quote_id: "quote123".to_string(),
                r#type: 0,
            })),
            metadata: std::collections::HashMap::new(),
        };

        assert_eq!(
            validate_event(&event),
            Err(ValidationError::InvalidPrice(151.0))
        );
    }

    #[test]
    fn test_missing_payload() {
        let event = market_event::MarketEvent {
            symbol: "AAPL".to_string(),
            exchange_id: "NASDAQ".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000000000000,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test123".to_string(),
            payload: None,
            metadata: std::collections::HashMap::new(),
        };

        assert_eq!(validate_event(&event), Err(ValidationError::MissingPayload));
    }

    #[test]
    fn test_empty_symbol() {
        let event = market_event::MarketEvent {
            symbol: "".to_string(),
            exchange_id: "NASDAQ".to_string(),
            sequence_num: 1,
            exchange_timestamp: 1700000000000000000,
            feed_handler_timestamp: 0,
            broker_timestamp: 0,
            event_id: "test123".to_string(),
            payload: Some(Payload::Trade(Trade {
                price: 150.25,
                quantity: 100,
                trade_id: "trade123".to_string(),
                side: 0,
                condition: 0,
            })),
            metadata: std::collections::HashMap::new(),
        };

        assert_eq!(validate_event(&event), Err(ValidationError::EmptySymbol));
    }
}
