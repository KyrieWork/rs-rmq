use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub enum Backoff {
    Fixed(Duration),
    Exponential { base: Duration, factor: u32 },
}

impl Backoff {
    pub fn compute_delay(&self, attempt: u32) -> Duration {
        match self {
            Backoff::Fixed(d) => *d,
            Backoff::Exponential { base, factor } => {
                let mult = factor.saturating_pow(attempt);
                *base * mult
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fixed_backoff() {
        let fixed_delay = Duration::from_secs(5);
        let backoff = Backoff::Fixed(fixed_delay);

        // Fixed backoff should return the same delay regardless of attempt number
        assert_eq!(backoff.compute_delay(0), fixed_delay);
        assert_eq!(backoff.compute_delay(1), fixed_delay);
        assert_eq!(backoff.compute_delay(5), fixed_delay);
        assert_eq!(backoff.compute_delay(100), fixed_delay);
    }

    #[test]
    fn test_exponential_backoff() {
        let base = Duration::from_secs(1);
        let factor = 2;
        let backoff = Backoff::Exponential { base, factor };

        // Test exponential progression: 1s, 2s, 4s, 8s, 16s
        assert_eq!(backoff.compute_delay(0), Duration::from_secs(1)); // 2^0 = 1
        assert_eq!(backoff.compute_delay(1), Duration::from_secs(2)); // 2^1 = 2
        assert_eq!(backoff.compute_delay(2), Duration::from_secs(4)); // 2^2 = 4
        assert_eq!(backoff.compute_delay(3), Duration::from_secs(8)); // 2^3 = 8
        assert_eq!(backoff.compute_delay(4), Duration::from_secs(16)); // 2^4 = 16
    }

    #[test]
    fn test_exponential_backoff_different_base() {
        let base = Duration::from_millis(500);
        let factor = 3;
        let backoff = Backoff::Exponential { base, factor };

        // Test with different base and factor
        assert_eq!(backoff.compute_delay(0), Duration::from_millis(500)); // 3^0 = 1
        assert_eq!(backoff.compute_delay(1), Duration::from_millis(1500)); // 3^1 = 3
        assert_eq!(backoff.compute_delay(2), Duration::from_millis(4500)); // 3^2 = 9
    }

    #[test]
    fn test_exponential_overflow_protection() {
        let base = Duration::from_secs(1);
        let factor = 2;
        let backoff = Backoff::Exponential { base, factor };

        // Test with very large attempt number to trigger saturating_pow
        let large_attempt = 50; // 2^50 would overflow u32
        let result = backoff.compute_delay(large_attempt);

        // Should not panic due to saturating_pow
        // The result should be very large but finite
        assert!(result.as_secs() > 0);
    }

    #[test]
    fn test_exponential_factor_one() {
        let base = Duration::from_secs(10);
        let factor = 1;
        let backoff = Backoff::Exponential { base, factor };

        // With factor=1, all attempts should return the base duration
        assert_eq!(backoff.compute_delay(0), base);
        assert_eq!(backoff.compute_delay(1), base);
        assert_eq!(backoff.compute_delay(10), base);
    }

    #[test]
    fn test_exponential_zero_attempt() {
        let base = Duration::from_secs(2);
        let factor = 3;
        let backoff = Backoff::Exponential { base, factor };

        // With attempt=0, factor^0 = 1, so result should equal base
        assert_eq!(backoff.compute_delay(0), base);
    }

    #[test]
    fn test_backoff_clone() {
        let fixed = Backoff::Fixed(Duration::from_secs(5));
        let fixed_clone = fixed.clone();
        assert_eq!(fixed.compute_delay(1), fixed_clone.compute_delay(1));

        let exponential = Backoff::Exponential {
            base: Duration::from_secs(1),
            factor: 2,
        };
        let exponential_clone = exponential.clone();
        assert_eq!(
            exponential.compute_delay(3),
            exponential_clone.compute_delay(3)
        );
    }

    #[test]
    fn test_backoff_debug() {
        let fixed = Backoff::Fixed(Duration::from_secs(5));
        let debug_str = format!("{:?}", fixed);
        assert!(debug_str.contains("Fixed"));

        let exponential = Backoff::Exponential {
            base: Duration::from_secs(1),
            factor: 2,
        };
        let debug_str = format!("{:?}", exponential);
        assert!(debug_str.contains("Exponential"));
        assert!(debug_str.contains("base"));
        assert!(debug_str.contains("factor"));
    }

    #[test]
    fn test_zero_duration_base() {
        let zero_base = Duration::from_secs(0);

        let fixed = Backoff::Fixed(zero_base);
        assert_eq!(fixed.compute_delay(5), zero_base);

        let exponential = Backoff::Exponential {
            base: zero_base,
            factor: 2,
        };
        assert_eq!(exponential.compute_delay(5), zero_base);
    }
}
