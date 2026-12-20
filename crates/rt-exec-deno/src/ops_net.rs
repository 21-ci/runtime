//! Ops behind guest `connect()` (`cloudflare:sockets`, `std:sockets/tcp`; docs/design/project-config.md
//! §10): connect, read, write, `startTls`, half-close and close over a [`GuardedTcp`] kept in the
//! isolate's resource table. Every connect goes through [`rt_host::HostHandle::tcp_connect`], which
//! applies the node/plan/service port rules, the host lists, the SSRF classifier and the byte budget.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use deno_core::serde_v8::ToJsBuffer;
use deno_core::{op2, JsBuffer, OpState};
use deno_error::JsErrorBox;
use rt_host::{GuardedTcp, TcpError, TcpMode, MAX_TCP_READ};
use serde::Serialize;


/// A task's guest socket. Named `rt…`: a kept isolate closes it with the task.
pub struct TcpRes(pub Arc<GuardedTcp>);

impl deno_core::Resource for TcpRes {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "rtTcp".into()
    }

    /// The task ended with the socket open: close it now (a pending read still holds the socket).
    fn close(self: Rc<Self>) {
        let sock = self.0.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move { sock.close().await });
        }
    }
}

fn err(e: TcpError) -> JsErrorBox {
    JsErrorBox::new("Error", e.code())
}

fn sock(state: &Rc<RefCell<OpState>>, rid: u32) -> Result<Arc<GuardedTcp>, JsErrorBox> {
    crate::ops::get_scoped_resource::<TcpRes>(&state.borrow(), rid)
        .map(|r| r.0.clone())
        .map_err(|_| JsErrorBox::new("Error", rt_types::codes::SOCKET_CLOSED))
}

#[derive(Serialize)]
pub struct TcpConnectOut {
    rid: u32,
    remote: String,
    local: String,
}

/// `connect(host, port, mode)`; `mode` is `off`, `on` or `starttls` (`secureTransport`).
#[op2]
#[serde]
pub async fn op_rt_tcp_connect(
    state: Rc<RefCell<OpState>>,
    #[string] host: String,
    #[smi] port: u32,
    #[string] mode: String,
) -> Result<TcpConnectOut, JsErrorBox> {
    let (h, scope) = {
        let st = state.borrow();
        let h = crate::ops::task_ops(&st)
            .map(|t| t.host.clone())
            .ok_or_else(|| JsErrorBox::new("Error", "unavailable"))?;
        (h, crate::ops::resource_scope(&st)?)
    };
    let mode = TcpMode::parse(Some(&mode)).ok_or_else(|| JsErrorBox::new("TypeError", "invalid_request"))?;
    let port = u16::try_from(port)
        .ok()
        .filter(|p| *p != 0)
        .ok_or_else(|| JsErrorBox::new("TypeError", "invalid_request"))?;
    let s = h.tcp_connect(&host, port, mode).await.map_err(err)?;
    let remote = s.remote_addr().to_string();
    let local = s.local_addr().map(|a| a.to_string()).unwrap_or_default();
    let rid = crate::ops::add_scoped_resource(&mut state.borrow_mut(), scope, TcpRes(Arc::new(s)))?;
    Ok(TcpConnectOut { rid, remote, local })
}

/// Up to `max` bytes; an empty buffer means the peer closed its side.
#[op2]
#[serde]
pub async fn op_rt_tcp_read(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
    #[smi] max: u32,
) -> Result<ToJsBuffer, JsErrorBox> {
    let s = sock(&state, rid)?;
    let max = (max as usize).clamp(1, MAX_TCP_READ);
    s.read(max).await.map(Into::into).map_err(err)
}

#[op2]
pub async fn op_rt_tcp_write(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
    #[buffer] data: JsBuffer,
) -> Result<(), JsErrorBox> {
    let s = sock(&state, rid)?;
    s.write(&data).await.map_err(err)
}

/// Upgrade a `starttls` socket to TLS.
#[op2]
pub async fn op_rt_tcp_start_tls(state: Rc<RefCell<OpState>>, #[smi] rid: u32) -> Result<(), JsErrorBox> {
    let s = sock(&state, rid)?;
    s.start_tls().await.map_err(err)
}

/// No more writes; reads continue.
#[op2]
pub async fn op_rt_tcp_shutdown(state: Rc<RefCell<OpState>>, #[smi] rid: u32) -> Result<(), JsErrorBox> {
    let s = sock(&state, rid)?;
    s.shutdown_write().await.map_err(err)
}

/// Close both directions and free the resource. Idempotent.
#[op2]
pub async fn op_rt_tcp_close(state: Rc<RefCell<OpState>>, #[smi] rid: u32) -> Result<(), JsErrorBox> {
    let taken = crate::ops::take_scoped_resource::<TcpRes>(&mut state.borrow_mut(), rid).ok();
    if let Some(r) = taken {
        r.0.close().await;
    }
    Ok(())
}
