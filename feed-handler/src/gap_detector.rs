use dashmap::DashMap;
use tracing::debug;

#[derive(Debug, Clone)]
pub struct GapInfo {
    pub symbol: String,
    pub expected: u64,
    pub received: u64,
    pub missing: Vec<u64>,
}

pub struct GapDetector {
    sequences: DashMap<String, SequenceTracker>,
    max_gap_size: usize,
}

struct SequenceTracker {
    last_sequence: u64,
    missing_sequences: Vec<u64>,
}

impl GapDetector {
    pub fn new(max_gap_size: usize) -> Self {
        Self {
            sequences: DashMap::new(),
            max_gap_size,
        }
    }

    pub fn check_gap(&self, symbol: &str, sequence: u64) -> Option<GapInfo> {
        let mut tracker =
            self.sequences
                .entry(symbol.to_string())
                .or_insert_with(|| SequenceTracker {
                    last_sequence: 0,
                    missing_sequences: Vec::new(),
                });

        if tracker.last_sequence == 0 {
            // First sequence for this symbol
            tracker.last_sequence = sequence;
            return None;
        }

        if sequence <= tracker.last_sequence {
            // Duplicate or out-of-order
            debug!(
                "Received out-of-order sequence for {}: {} (last: {})",
                symbol, sequence, tracker.last_sequence
            );
            return None;
        }

        if sequence > tracker.last_sequence + 1 {
            // Gap detected
            let missing: Vec<u64> = (tracker.last_sequence + 1..sequence).collect();
            tracker.missing_sequences.extend(missing.clone());

            // Keep only recent missing sequences
            if tracker.missing_sequences.len() > self.max_gap_size {
                let excess = tracker.missing_sequences.len() - self.max_gap_size;
                tracker.missing_sequences.drain(0..excess);
            }

            let expected = tracker.last_sequence + 1;
            tracker.last_sequence = sequence;

            return Some(GapInfo {
                symbol: symbol.to_string(),
                expected,
                received: sequence,
                missing,
            });
        }

        tracker.last_sequence = sequence;
        None
    }

    pub fn fill_gap(&self, symbol: &str, sequences: &[u64]) {
        if let Some(mut tracker) = self.sequences.get_mut(symbol) {
            tracker
                .missing_sequences
                .retain(|seq| !sequences.contains(seq));
        }
    }

    pub fn get_missing_sequences(&self, symbol: &str) -> Option<Vec<u64>> {
        self.sequences
            .get(symbol)
            .map(|tracker| tracker.missing_sequences.clone())
    }

    #[allow(dead_code)]
    pub fn reset(&self, symbol: &str) {
        self.sequences.remove(symbol);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_no_gap() {
        let detector = GapDetector::new(100);
        assert!(detector.check_gap("AAPL", 1).is_none());
        assert!(detector.check_gap("AAPL", 2).is_none());
        assert!(detector.check_gap("AAPL", 3).is_none());
    }

    #[test]
    fn test_single_gap() {
        let detector = GapDetector::new(100);
        assert!(detector.check_gap("AAPL", 1).is_none());

        let gap = detector.check_gap("AAPL", 3);
        assert!(gap.is_some());
        let gap = gap.unwrap();
        assert_eq!(gap.missing, vec![2]);
    }

    #[test]
    fn test_multiple_gaps() {
        let detector = GapDetector::new(100);
        assert!(detector.check_gap("AAPL", 1).is_none());

        let gap = detector.check_gap("AAPL", 5);
        assert!(gap.is_some());
        let gap = gap.unwrap();
        assert_eq!(gap.missing, vec![2, 3, 4]);
    }

    #[test]
    fn test_out_of_order() {
        let detector = GapDetector::new(100);
        assert!(detector.check_gap("AAPL", 5).is_none());
        assert!(detector.check_gap("AAPL", 3).is_none()); // Out of order, should be ignored
        assert!(detector.check_gap("AAPL", 6).is_none()); // No gap from 5 to 6
    }

    #[test]
    fn test_fill_gap() {
        let detector = GapDetector::new(100);
        assert!(detector.check_gap("AAPL", 1).is_none());

        let gap = detector.check_gap("AAPL", 4);
        assert!(gap.is_some());

        detector.fill_gap("AAPL", &[2, 3]);

        let missing = detector.get_missing_sequences("AAPL").unwrap();
        assert!(missing.is_empty());
    }
}
