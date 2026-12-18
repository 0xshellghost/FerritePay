use std::{
    env,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub open_duration: Duration,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            open_duration: Duration::from_secs(15),
        }
    }
}

impl CircuitBreakerConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Some(threshold) = env::var("BANK_CB_FAILURE_THRESHOLD")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
        {
            cfg.failure_threshold = threshold.max(1);
        }
        if let Some(open_secs) = env::var("BANK_CB_OPEN_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            cfg.open_duration = Duration::from_secs(open_secs.max(1));
        }
        cfg
    }
}

#[derive(Debug)]
enum CircuitState {
    Closed { consecutive_failures: u32 },
    Open { opened_at: Instant },
    HalfOpen { probe_in_flight: bool },
}

#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,
    state: Arc<Mutex<CircuitState>>,
}

impl CircuitBreaker {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            config,
            state: Arc::new(Mutex::new(CircuitState::Closed {
                consecutive_failures: 0,
            })),
        }
    }

    pub fn allow_request(&self) -> Result<(), String> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match &mut *guard {
            CircuitState::Closed { .. } => Ok(()),
            CircuitState::Open { opened_at } => {
                if opened_at.elapsed() >= self.config.open_duration {
                    *guard = CircuitState::HalfOpen {
                        probe_in_flight: true,
                    };
                    tracing::info!("Bank circuit breaker transitioning OPEN -> HALF_OPEN");
                    Ok(())
                } else {
                    Err("Bank circuit breaker is open".into())
                }
            }
            CircuitState::HalfOpen { probe_in_flight } => {
                if *probe_in_flight {
                    Err("Bank circuit breaker is half-open (probe in flight)".into())
                } else {
                    *probe_in_flight = true;
                    Ok(())
                }
            }
        }
    }

    pub fn record_success(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*guard, CircuitState::Closed { .. }) {
            tracing::info!("Bank circuit breaker closed after healthy response");
        }
        *guard = CircuitState::Closed {
            consecutive_failures: 0,
        };
    }

    pub fn record_failure(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match &mut *guard {
            CircuitState::Closed {
                consecutive_failures,
            } => {
                *consecutive_failures += 1;
                if *consecutive_failures >= self.config.failure_threshold {
                    tracing::warn!(
                        "Bank circuit breaker opened after {} consecutive failures",
                        *consecutive_failures
                    );
                    *guard = CircuitState::Open {
                        opened_at: Instant::now(),
                    };
                }
            }
            CircuitState::HalfOpen { .. } => {
                tracing::warn!("Bank circuit breaker probe failed; re-opening circuit");
                *guard = CircuitState::Open {
                    opened_at: Instant::now(),
                };
            }
            CircuitState::Open { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_after_threshold_and_closes_after_half_open_success() {
        let cb = CircuitBreaker::new(CircuitBreakerConfig {
            failure_threshold: 2,
            open_duration: Duration::from_millis(25),
        });

        assert!(cb.allow_request().is_ok());
        cb.record_failure();
        assert!(cb.allow_request().is_ok());

        cb.record_failure();
        assert!(cb.allow_request().is_err());

        std::thread::sleep(Duration::from_millis(30));

        // First probe is admitted, concurrent second caller is rejected while probe is in flight.
        assert!(cb.allow_request().is_ok());
        assert!(cb.allow_request().is_err());

        cb.record_success();
        assert!(cb.allow_request().is_ok());
    }

    #[test]
    fn half_open_failure_reopens_circuit() {
        let cb = CircuitBreaker::new(CircuitBreakerConfig {
            failure_threshold: 1,
            open_duration: Duration::from_millis(20),
        });

        assert!(cb.allow_request().is_ok());
        cb.record_failure();
        assert!(cb.allow_request().is_err());

        std::thread::sleep(Duration::from_millis(25));
        assert!(cb.allow_request().is_ok());
        cb.record_failure();
        assert!(cb.allow_request().is_err());
    }
}
