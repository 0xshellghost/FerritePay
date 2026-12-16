use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct MockBankClient {
    client: reqwest::Client,
    base_url: String,
}

#[derive(Debug, Serialize)]
struct AuthorizeRequest {
    payment_id: Uuid,
    amount: i64,
    currency: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum BankStatus {
    Authorized,
    Declined,
}

#[derive(Debug, Deserialize)]
struct BankResponse {
    bank_tx_id: String,
    status: BankStatus,
    failure_reason: Option<String>,
}

#[derive(Debug)]
pub enum BankOutcome {
    Authorized { bank_tx_id: String },
    Declined { bank_tx_id: String, reason: String },
    TimeoutOrUnavailable(String),
}

impl MockBankClient {
    pub fn new(base_url: String) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("Failed to build reqwest client");

        Self { client, base_url }
    }

    pub async fn authorize(&self, payment_id: Uuid, amount: i64, currency: &str) -> BankOutcome {
        let url = format!("{}/authorize", self.base_url.trim_end_matches('/'));
        let body = AuthorizeRequest {
            payment_id,
            amount,
            currency: currency.to_string(),
        };

        match self.client.post(&url).json(&body).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<BankResponse>().await {
                Ok(data) => match data.status {
                    BankStatus::Authorized => BankOutcome::Authorized {
                        bank_tx_id: data.bank_tx_id,
                    },
                    BankStatus::Declined => BankOutcome::Declined {
                        bank_tx_id: data.bank_tx_id,
                        reason: data
                            .failure_reason
                            .unwrap_or_else(|| "Declined by bank".into()),
                    },
                },
                Err(e) => BankOutcome::TimeoutOrUnavailable(format!("Invalid bank response: {e}")),
            },
            Ok(resp) => {
                BankOutcome::TimeoutOrUnavailable(format!("Bank returned HTTP {}", resp.status()))
            }
            Err(e) => BankOutcome::TimeoutOrUnavailable(format!("Bank request failed: {e}")),
        }
    }
}
