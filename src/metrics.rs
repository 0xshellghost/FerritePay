use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

const LATENCY_BUCKETS_MS: [u64; 9] = [5, 10, 25, 50, 100, 250, 500, 1000, 5000];

#[derive(Clone, Default)]
pub struct MetricsRegistry {
    inner: Arc<MetricsInner>,
}

#[derive(Default)]
struct MetricsInner {
    http_2xx: AtomicU64,
    http_4xx: AtomicU64,
    http_5xx: AtomicU64,
    http_other: AtomicU64,
    latency_buckets: [AtomicU64; 10], // 9 finite bounds + +Inf
    latency_sum_ms: AtomicU64,
    latency_count: AtomicU64,
    rate_limit_exceeded: AtomicU64,
    payments_authorized: AtomicU64,
    payments_pending: AtomicU64,
    payments_captured: AtomicU64,
    payments_refunded: AtomicU64,
    payments_voided: AtomicU64,
    payouts_created: AtomicU64,
    bank_webhooks_verified: AtomicU64,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_http(&self, status_code: u16, latency_ms: u64) {
        match status_code {
            200..=299 => self.inner.http_2xx.fetch_add(1, Ordering::Relaxed),
            400..=499 => self.inner.http_4xx.fetch_add(1, Ordering::Relaxed),
            500..=599 => self.inner.http_5xx.fetch_add(1, Ordering::Relaxed),
            _ => self.inner.http_other.fetch_add(1, Ordering::Relaxed),
        };

        self.inner
            .latency_sum_ms
            .fetch_add(latency_ms, Ordering::Relaxed);
        self.inner.latency_count.fetch_add(1, Ordering::Relaxed);

        let idx = LATENCY_BUCKETS_MS
            .iter()
            .position(|&bound| latency_ms <= bound)
            .unwrap_or(9);
        self.inner.latency_buckets[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rate_limit_exceeded(&self) {
        self.inner
            .rate_limit_exceeded
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payment_authorized(&self) {
        self.inner
            .payments_authorized
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payment_pending(&self) {
        self.inner.payments_pending.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payment_captured(&self) {
        self.inner.payments_captured.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payment_refunded(&self) {
        self.inner.payments_refunded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payment_voided(&self) {
        self.inner.payments_voided.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_payout_created(&self) {
        self.inner.payouts_created.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_bank_webhook_verified(&self) {
        self.inner
            .bank_webhooks_verified
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn total_http_requests(&self) -> u64 {
        self.inner.latency_count.load(Ordering::Relaxed)
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);

        out.push_str(
            "# HELP paymentgateway_http_requests_total Total HTTP requests by status class.\n",
        );
        out.push_str("# TYPE paymentgateway_http_requests_total counter\n");
        out.push_str(&format!(
            "paymentgateway_http_requests_total{{status=\"2xx\"}} {}\n",
            self.inner.http_2xx.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "paymentgateway_http_requests_total{{status=\"4xx\"}} {}\n",
            self.inner.http_4xx.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "paymentgateway_http_requests_total{{status=\"5xx\"}} {}\n",
            self.inner.http_5xx.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "paymentgateway_http_requests_total{{status=\"other\"}} {}\n",
            self.inner.http_other.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP paymentgateway_http_request_duration_ms HTTP request latency histogram in milliseconds.\n");
        out.push_str("# TYPE paymentgateway_http_request_duration_ms histogram\n");
        let mut cumulative: u64 = 0;
        for (i, bound) in LATENCY_BUCKETS_MS.iter().enumerate() {
            cumulative += self.inner.latency_buckets[i].load(Ordering::Relaxed);
            out.push_str(&format!(
                "paymentgateway_http_request_duration_ms_bucket{{le=\"{bound}\"}} {cumulative}\n"
            ));
        }
        cumulative += self.inner.latency_buckets[9].load(Ordering::Relaxed);
        out.push_str(&format!(
            "paymentgateway_http_request_duration_ms_bucket{{le=\"+Inf\"}} {cumulative}\n"
        ));
        out.push_str(&format!(
            "paymentgateway_http_request_duration_ms_sum {}\n",
            self.inner.latency_sum_ms.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "paymentgateway_http_request_duration_ms_count {}\n",
            self.inner.latency_count.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP paymentgateway_rate_limit_exceeded_total Total requests rejected with HTTP 429.\n");
        out.push_str("# TYPE paymentgateway_rate_limit_exceeded_total counter\n");
        out.push_str(&format!(
            "paymentgateway_rate_limit_exceeded_total {}\n",
            self.inner.rate_limit_exceeded.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP paymentgateway_payment_actions_total Gateway payment and settlement events.\n",
        );
        out.push_str("# TYPE paymentgateway_payment_actions_total counter\n");
        for (action, counter) in [
            ("authorized", &self.inner.payments_authorized),
            ("pending", &self.inner.payments_pending),
            ("captured", &self.inner.payments_captured),
            ("refunded", &self.inner.payments_refunded),
            ("voided", &self.inner.payments_voided),
            ("payout", &self.inner.payouts_created),
            ("bank_webhook", &self.inner.bank_webhooks_verified),
        ] {
            out.push_str(&format!(
                "paymentgateway_payment_actions_total{{action=\"{action}\"}} {}\n",
                counter.load(Ordering::Relaxed)
            ));
        }

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_cumulative_histogram_and_counters() {
        let m = MetricsRegistry::new();
        m.observe_http(200, 3);
        m.observe_http(201, 45);
        m.observe_http(404, 120);
        m.observe_http(503, 7_500);
        m.inc_rate_limit_exceeded();
        m.inc_payment_authorized();
        m.inc_payment_captured();

        let text = m.render_prometheus();
        assert!(text.contains("paymentgateway_http_requests_total{status=\"2xx\"} 2\n"));
        assert!(text.contains("paymentgateway_http_requests_total{status=\"4xx\"} 1\n"));
        assert!(text.contains("paymentgateway_http_requests_total{status=\"5xx\"} 1\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_bucket{le=\"5\"} 1\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_bucket{le=\"50\"} 2\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_bucket{le=\"250\"} 3\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_bucket{le=\"+Inf\"} 4\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_sum 7668\n"));
        assert!(text.contains("paymentgateway_http_request_duration_ms_count 4\n"));
        assert!(text.contains("paymentgateway_rate_limit_exceeded_total 1\n"));
        assert!(text.contains("paymentgateway_payment_actions_total{action=\"captured\"} 1\n"));
    }
}
