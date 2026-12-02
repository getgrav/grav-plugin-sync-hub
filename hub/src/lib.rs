//! grav-sync-hub: a small server-sent events hub for Grav Sync.

pub mod config;
pub mod hub;
pub mod server;
pub mod token;

use config::Config;
use hub::Hub;
use server::AppState;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Expire presence every second and collect unused topics every ten.
pub fn spawn_sweeper(hub: Arc<Hub>, mut shutdown: watch::Receiver<bool>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut n: u64 = 0;
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = shutdown.changed() => return,
            }
            n += 1;
            hub.sweep(n % 10 == 0);
        }
    });
}

/// A running hub on an already-bound listener. Used by `main` and the tests.
pub struct Running {
    pub state: server::Shared,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    /// Stop like the binary does: end the streams, then give connections
    /// `grace` to finish before cutting them off.
    pub async fn stop_within(self, grace: Duration) -> bool {
        self.state.hub.close_streams();
        let _ = self.shutdown.send(true);
        let mut task = self.task;
        match tokio::time::timeout(grace, &mut task).await {
            Ok(_) => true,
            Err(_) => {
                task.abort();
                false
            }
        }
    }

    pub async fn stop(self) {
        self.stop_within(Duration::from_secs(5)).await;
    }
}

/// Serve plain HTTP on `listener` until `stop()`.
pub fn start(cfg: &Config, listener: TcpListener) -> Running {
    let (tx, rx) = watch::channel(false);
    let hub = Hub::new(cfg);
    spawn_sweeper(hub.clone(), rx.clone());
    let state = AppState::new(cfg, hub);
    let app = server::router(state.clone(), cfg);
    let mut wait = rx;
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = wait.changed().await;
            })
            .await;
    });
    Running { state, shutdown: tx, task }
}
