use anyhow::{Context, Result, anyhow};
use arrow_flight::flight_service_server::FlightService;
use common::flight::auth::FlightAuthInterceptor;
use std::{net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet};
use tonic::transport::{Server, server::TcpIncoming};

pub async fn bind(name: &str, addr: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(addr)
        .await
        .with_context(|| format!("Failed to bind {name} on {addr}"))
}

#[derive(Default)]
pub struct Listeners {
    tasks: JoinSet<Result<&'static str>>,
    stops: Vec<oneshot::Sender<()>>,
}

impl Listeners {
    pub fn spawn<F>(&mut self, name: &'static str, start: impl FnOnce(oneshot::Receiver<()>) -> F)
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        self.stops.push(tx);
        let serve = start(rx);
        self.tasks.spawn(async move {
            serve
                .await
                .with_context(|| format!("{name} listener failed"))?;
            Ok(name)
        });
    }

    pub fn flight<T: FlightService>(
        &mut self,
        name: &'static str,
        listener: TcpListener,
        service: T,
        auth: Option<FlightAuthInterceptor>,
    ) {
        self.spawn(name, |stop| async move {
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            let shutdown = async {
                let _ = stop.await;
            };
            let mut server = Server::builder();
            let router = match auth {
                Some(auth) => server.add_service(
                    common::flight::flight_service_server_with_interceptor(service, move |req| {
                        auth.intercept(req)
                    }),
                ),
                None => server.add_service(common::flight::flight_service_server(service)),
            };
            router
                .serve_with_incoming_shutdown(incoming, shutdown)
                .await?;
            Ok(())
        });
    }

    async fn unexpected_exit(&mut self) -> Result<()> {
        let task = self
            .tasks
            .join_next()
            .await
            .context("No listeners running")?;
        let name = task.context("Listener task failed")??;
        Err(anyhow!("{name} listener exited unexpectedly"))
    }

    async fn drain(&mut self) -> Result<()> {
        for stop in self.stops.drain(..) {
            let _ = stop.send(());
        }
        let mut result = Ok(());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match tokio::time::timeout_at(deadline, self.tasks.join_next()).await {
                Ok(Some(task)) => {
                    let outcome = task
                        .context("Listener task failed")
                        .and_then(|r| r.map(|_| ()));
                    result = result.and(outcome);
                }
                Ok(None) => return result,
                Err(_) => {
                    self.tasks.shutdown().await;
                    return Err(anyhow!("Listener drain timed out"));
                }
            }
        }
    }
}

pub async fn supervise(
    ingress: &mut Listeners,
    backends: &mut Listeners,
    ready: impl Future<Output = Result<()>>,
    shutdown: impl Future<Output = std::io::Result<()>>,
) -> Result<()> {
    tokio::pin!(shutdown, ready);
    let mut started = false;
    let result = loop {
        tokio::select! {
            biased;
            exit = ingress.unexpected_exit() => break exit,
            exit = backends.unexpected_exit() => break exit,
            signal = &mut shutdown => break signal.context("Failed to listen for Ctrl+C"),
            init = &mut ready, if !started => {
                if let Err(error) = init { break Err(error); }
                started = true;
                tracing::info!("All services started successfully");
            }
        }
    };
    // OTLP requests can still be forwarding to the writer while they drain.
    let incoming = ingress.drain().await;
    let outgoing = backends.drain().await;
    result.and(incoming).and(outgoing)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn listener_failure_drains_both_ingress_tasks_before_writer() {
        let mut ingress = Listeners::default();
        let mut backends = Listeners::default();
        let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
        for name in ["gRPC", "HTTP"] {
            let tx = events.clone();
            ingress.spawn(name, |stop| async move {
                stop.await?;
                tx.send(name)?;
                Ok(())
            });
        }
        backends.spawn("writer", |stop| async move {
            stop.await?;
            events.send("writer")?;
            Ok(())
        });
        backends.spawn("querier", |_| async { anyhow::bail!("connection failed") });
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            supervise(
                &mut ingress,
                &mut backends,
                async { Ok(()) },
                std::future::pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.root_cause().to_string(), "connection failed");
        let mut first = [received.try_recv().unwrap(), received.try_recv().unwrap()];
        first.sort();
        assert_eq!(first, ["HTTP", "gRPC"]);
        assert_eq!(received.try_recv().unwrap(), "writer");
    }
}
