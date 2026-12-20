//! Response lifetime accounting, independent of scheduler admission and guest execution.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};
use std::time::Instant;

use futures_util::Stream;
use parking_lot::Mutex;
use rt_types::{Body, BodyError, ServiceId};

fn registry() -> &'static Mutex<HashMap<ServiceId, usize>> {
    static ACTIVE: LazyLock<Mutex<HashMap<ServiceId, usize>>> = LazyLock::new(Mutex::default);
    &ACTIVE
}

/// Actual outstanding response bodies and accepted WebSocket lifetimes, not admission slots.
pub fn active_streams(service: ServiceId) -> usize {
    registry().lock().get(&service).copied().unwrap_or(0)
}

/// Move this guard into the transport owner; drop on close, cancellation or failed upgrade.
pub struct ActiveStreamGuard {
    service: ServiceId,
    started: Instant,
    bytes: u64,
    outcome: &'static str,
}

impl ActiveStreamGuard {
    pub fn new(service: ServiceId) -> Self {
        *registry().lock().entry(service).or_default() += 1;
        Self {
            service,
            started: Instant::now(),
            bytes: 0,
            outcome: "dropped",
        }
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        let mut active = registry().lock();
        if let Some(count) = active.get_mut(&self.service) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.service);
            }
        }
        drop(active);
        tracing::debug!(
            service_id = %self.service, phase = "response_complete",
            elapsed_us = self.started.elapsed().as_micros() as u64,
            bytes = self.bytes, outcome = self.outcome, "response transport lifetime"
        );
    }
}

struct TrackedBody {
    body: Body,
    guard: Option<ActiveStreamGuard>,
}

impl Stream for TrackedBody {
    type Item = Result<bytes::Bytes, BodyError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let result = Pin::new(&mut self.body).poll_next(cx);
        match &result {
            Poll::Ready(Some(Ok(bytes))) => {
                if let Some(guard) = &mut self.guard {
                    guard.bytes = guard.bytes.saturating_add(bytes.len() as u64);
                }
            }
            Poll::Ready(Some(Err(_))) | Poll::Ready(None) => {
                if let Some(mut guard) = self.guard.take() {
                    guard.outcome = if matches!(&result, Poll::Ready(None)) {
                        "complete"
                    } else {
                        "error"
                    };
                }
            }
            Poll::Pending => {}
        }
        result
    }
}

/// Attach before releasing admission so migration cannot observe a false drained interval.
pub fn track_stream(service: ServiceId, body: Body) -> Body {
    let len = body.exact_len();
    if len == Some(0) {
        return body;
    }
    let tracked = TrackedBody {
        body,
        guard: Some(ActiveStreamGuard::new(service)),
    };
    match len {
        Some(len) => Body::from_stream_sized(tracked, len),
        None => Body::from_stream(tracked),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn a_body_remains_active_until_eof_or_drop() {
        let service = ServiceId::from_u128(0x73747265616d01);
        let (tx, body) = rt_types::body_channel(1);
        let mut body = track_stream(service, body);
        assert_eq!(active_streams(service), 1);
        tx.send(bytes::Bytes::from_static(b"hello")).await.unwrap();
        assert_eq!(body.next().await.unwrap().unwrap(), "hello");
        assert_eq!(active_streams(service), 1);
        drop(tx);
        assert!(body.next().await.is_none());
        assert_eq!(
            active_streams(service),
            0,
            "EOF releases even if the wrapper is retained"
        );
        drop(body);
        assert_eq!(active_streams(service), 0);
        let body = track_stream(service, Body::from_bytes("abandoned"));
        assert_eq!(active_streams(service), 1);
        drop(body);
        assert_eq!(active_streams(service), 0);
    }

    #[tokio::test]
    async fn errors_release_once_and_service_counts_are_isolated() {
        let service = ServiceId::from_u128(0x73747265616d02);
        let other = ServiceId::from_u128(0x73747265616d03);
        let guard = ActiveStreamGuard::new(other);
        let (tx, body) = rt_types::body_channel(1);
        let mut body = track_stream(service, body);
        tx.abort(rt_types::BodyError::Aborted("test".into())).await;
        assert!(body.next().await.unwrap().is_err());
        assert_eq!(active_streams(service), 0);
        assert_eq!(active_streams(other), 1);
        drop(body);
        drop(guard);
        assert_eq!(active_streams(other), 0);
    }
}
