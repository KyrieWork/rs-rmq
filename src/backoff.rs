use std::time::Duration;

#[derive(Debug, Clone)]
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
