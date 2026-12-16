use axum:: {
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};

use serde_json::Value;
use sqlx::{PgPool,Row};
use sha2::{Digest, Sha256};

use crate::domain::{AppError, CreatePaymentRequest, Payment, PaymentStatus};

pub async fn create_payment(
    State(pool): State<PgPool>,
    
){

}