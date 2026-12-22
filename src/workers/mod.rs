pub mod outbox;
pub mod reconciliation;
pub mod retention;

pub(super) fn read_env_u64(key: &str) -> Option<u64> {
    std::env::var(key).ok()?.trim().parse::<u64>().ok()
}
