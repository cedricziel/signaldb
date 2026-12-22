//! Process shutdown: the signals that request it and the time servers get to
//! finish open requests.

use std::io;
use std::time::Duration;

/// How long servers may take to finish open requests after a shutdown signal.
///
/// Docker kills a container 10 seconds after SIGTERM by default, and WAL and
/// telemetry flushes still have to run after the drain.
pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// The operating system's shutdown requests: SIGINT and SIGTERM on Unix,
/// Ctrl+C on Windows.
pub struct ShutdownSignal {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(windows)]
    ctrl_c: tokio::signal::windows::CtrlC,
}

impl ShutdownSignal {
    /// Installs the handlers immediately, so a signal that arrives before
    /// [`Self::recv`] is polled is kept. Call this before the service accepts
    /// requests or reports readiness.
    pub fn install() -> io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Ok(Self {
                interrupt: signal(SignalKind::interrupt())?,
                terminate: signal(SignalKind::terminate())?,
            })
        }
        #[cfg(windows)]
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
        })
    }

    /// Waits for the first shutdown request.
    pub async fn recv(mut self) {
        #[cfg(unix)]
        let signal = tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        };
        #[cfg(windows)]
        let signal = {
            self.ctrl_c.recv().await;
            "Ctrl+C"
        };
        tracing::info!(signal, "Received shutdown signal");
    }
}

/// Waits up to `budget` for `servers` to finish their open requests. Returns
/// `None` if they did not, which leaves those requests unfinished.
pub async fn drain<F: Future>(budget: Duration, servers: F) -> Option<F::Output> {
    let drained = tokio::time::timeout(budget, servers).await.ok();
    if drained.is_none() {
        tracing::warn!(
            ?budget,
            "Requests still open after the drain timeout, abandoning them"
        );
    }
    drained
}
