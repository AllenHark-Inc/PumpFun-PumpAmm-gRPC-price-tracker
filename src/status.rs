use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Debug, Clone, Default)]
pub enum GrpcState {
    #[default]
    Idle,
    Connecting,
    Connected { since: Instant },
    Backoff { reason: String, retry_at: Instant },
}

#[derive(Debug, Clone, Default)]
pub struct RpcStats {
    pub ok_count: u64,
    pub err_count: u64,
    pub inflight: u32,
    pub last_ok: Option<Instant>,
    pub last_err: Option<Instant>,
    pub last_err_msg: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Status {
    pub grpc: GrpcState,
    pub rpc: RpcStats,
    pub events_total: u64,
    pub events_dropped: u64,
    pub last_event_at: Option<Instant>,
}

pub type SharedStatus = Arc<Mutex<Status>>;

pub fn new_shared() -> SharedStatus {
    Arc::new(Mutex::new(Status::default()))
}

pub fn set_grpc(status: &SharedStatus, new: GrpcState) {
    if let Ok(mut s) = status.lock() {
        s.grpc = new;
    }
}

pub fn record_event(status: &SharedStatus) {
    if let Ok(mut s) = status.lock() {
        s.events_total += 1;
        s.last_event_at = Some(Instant::now());
    }
}

pub fn record_event_dropped(status: &SharedStatus) {
    if let Ok(mut s) = status.lock() {
        s.events_dropped += 1;
    }
}

pub fn rpc_inflight_inc(status: &SharedStatus) {
    if let Ok(mut s) = status.lock() {
        s.rpc.inflight = s.rpc.inflight.saturating_add(1);
    }
}

pub fn rpc_inflight_dec(status: &SharedStatus) {
    if let Ok(mut s) = status.lock() {
        s.rpc.inflight = s.rpc.inflight.saturating_sub(1);
    }
}

pub fn rpc_record_ok(status: &SharedStatus) {
    if let Ok(mut s) = status.lock() {
        s.rpc.ok_count += 1;
        s.rpc.last_ok = Some(Instant::now());
    }
}

pub fn rpc_record_err(status: &SharedStatus, msg: impl Into<String>) {
    if let Ok(mut s) = status.lock() {
        s.rpc.err_count += 1;
        s.rpc.last_err = Some(Instant::now());
        s.rpc.last_err_msg = Some(msg.into());
    }
}

pub fn snapshot(status: &SharedStatus) -> Status {
    status.lock().map(|s| s.clone()).unwrap_or_default()
}
