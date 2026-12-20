//! Resource-backed TCP; all network authority stays in `HostHandle::tcp_connect`.
use rt_host::egress_tcp::{GuardedTcp, TcpError, TcpMode, MAX_TCP_READ};
use wasmtime::component::Resource;

use crate::host_wit::wit::std::host::tcp;
use crate::state::WasmState;

/// An owned stream. Closing releases its permit even before the guest drops the resource.
pub struct TcpConnection {
    stream: Option<GuardedTcp>,
}

fn error(code: &str) -> tcp::Error {
    tcp::Error {
        code: code.to_string(),
        message: code.to_string(),
    }
}

fn transport_error(e: TcpError) -> tcp::Error {
    error(e.code())
}

impl WasmState {
    fn tcp_stream(&self, resource: &Resource<TcpConnection>) -> Result<&GuardedTcp, tcp::Error> {
        self.table
            .get(resource)
            .ok()
            .and_then(|c| c.stream.as_ref())
            .ok_or_else(|| error("socket_closed"))
    }
}

impl tcp::Host for WasmState {
    async fn connect(
        &mut self,
        host: String,
        port: u16,
        secure: tcp::Transport,
    ) -> Result<Resource<TcpConnection>, tcp::Error> {
        let mode = match secure {
            tcp::Transport::Plain => TcpMode::Plain,
            tcp::Transport::Tls => TcpMode::Tls,
            tcp::Transport::Starttls => TcpMode::StartTls,
        };
        let stream = self
            .clock
            .io(self.host.tcp_connect(&host, port, mode))
            .await
            .map_err(transport_error)?;
        // Do not park a component holding task-scoped TCP resources. Store destruction on
        // success, trap or cancellation closes every remaining stream and frees its permit.
        self.tcp_used = true;
        self.table
            .push(TcpConnection { stream: Some(stream) })
            .map_err(|_| error("internal"))
    }
}

impl tcp::HostConnection for WasmState {
    async fn read(&mut self, this: Resource<TcpConnection>, max_bytes: u32) -> Result<Vec<u8>, tcp::Error> {
        if max_bytes == 0 || max_bytes as usize > MAX_TCP_READ {
            return Err(error("validation_failed"));
        }
        self.clock
            .io(self.tcp_stream(&this)?.read(max_bytes as usize))
            .await
            .map_err(transport_error)
    }

    async fn write(&mut self, this: Resource<TcpConnection>, data: Vec<u8>) -> Result<(), tcp::Error> {
        if data.len() > MAX_TCP_READ {
            return Err(error("validation_failed"));
        }
        self.clock
            .io(self.tcp_stream(&this)?.write(&data))
            .await
            .map_err(transport_error)
    }

    async fn shutdown_write(&mut self, this: Resource<TcpConnection>) -> Result<(), tcp::Error> {
        self.clock
            .io(self.tcp_stream(&this)?.shutdown_write())
            .await
            .map_err(transport_error)
    }

    async fn start_tls(&mut self, this: Resource<TcpConnection>) -> Result<(), tcp::Error> {
        self.clock
            .io(self.tcp_stream(&this)?.start_tls())
            .await
            .map_err(transport_error)
    }

    async fn close(&mut self, this: Resource<TcpConnection>) {
        if let Ok(connection) = self.table.get_mut(&this) {
            connection.stream.take();
        }
    }

    async fn drop(&mut self, this: Resource<TcpConnection>) -> wasmtime::Result<()> {
        self.table.delete(this)?;
        Ok(())
    }
}
