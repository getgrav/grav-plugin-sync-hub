use clap::Parser;
use grav_sync_hub::config::{self, Config};
use grav_sync_hub::hub::Hub;
use grav_sync_hub::server::{self, AppState};
use grav_sync_hub::spawn_sweeper;
use std::process::ExitCode;
use tokio::sync::watch;
use tracing::Level;

fn main() -> ExitCode {
    if let Err(e) = config::load_env_file_from_args() {
        eprintln!("grav-sync-hub: {e}");
        return ExitCode::from(2);
    }
    let cfg = Config::parse();
    if let Err(e) = cfg.validate() {
        eprintln!("grav-sync-hub: {e}");
        return ExitCode::from(2);
    }
    let level = match cfg.log_level.to_ascii_lowercase().as_str() {
        "error" => Level::ERROR,
        "warn" => Level::WARN,
        "debug" => Level::DEBUG,
        "trace" => Level::TRACE,
        _ => Level::INFO,
    };
    // Colours only on a terminal; a log file or the journal gets plain text.
    let ansi = std::io::IsTerminal::is_terminal(&std::io::stdout());
    tracing_subscriber::fmt().with_max_level(level).with_target(false).with_ansi(ansi).init();

    let runtime = match tokio::runtime::Builder::new_multi_thread().worker_threads(cfg.worker_threads()).enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("grav-sync-hub: cannot start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(cfg)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cfg: Config) -> Result<(), String> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let hub = Hub::new(&cfg);
    spawn_sweeper(hub.clone(), shutdown_rx.clone());
    let state = AppState::new(&cfg, hub.clone());

    #[cfg(unix)]
    let socket_task = match &cfg.socket {
        Some(path) => Some(serve_socket(path, server::socket_router(state.clone(), &cfg), shutdown_rx.clone())?),
        None => None,
    };
    #[cfg(not(unix))]
    if cfg.socket.is_some() {
        return Err("--socket needs a Unix platform".into());
    }

    let app = server::router(state, &cfg);
    let tcp = tokio::spawn(serve_tcp(cfg.clone(), app, shutdown_rx.clone()));

    wait_for_signal().await;
    tracing::info!("shutting down");
    // End the event streams first, or graceful shutdown waits on them forever.
    hub.close_streams();
    let _ = shutdown_tx.send(true);
    let result = tcp.await.map_err(|e| e.to_string())?;
    #[cfg(unix)]
    if let Some(task) = socket_task {
        let _ = task.await;
        if let Some(path) = &cfg.socket {
            let _ = std::fs::remove_file(path);
        }
    }
    result
}

async fn serve_tcp(cfg: Config, app: axum::Router, mut shutdown: watch::Receiver<bool>) -> Result<(), String> {
    #[cfg(feature = "tls")]
    if let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) {
        let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
            .await
            .map_err(|e| format!("cannot load TLS certificate: {e}"))?;
        let handle = axum_server::Handle::new();
        let h = handle.clone();
        tokio::spawn(async move {
            let _ = shutdown.changed().await;
            h.graceful_shutdown(Some(std::time::Duration::from_secs(5)));
        });
        tracing::info!(version = env!("CARGO_PKG_VERSION"), "listening on https://{}", cfg.listen);
        return axum_server::bind_rustls(cfg.listen, tls)
            .handle(handle)
            .serve(app.into_make_service())
            .await
            .map_err(|e| format!("cannot serve on {}: {e}", cfg.listen));
    }
    #[cfg(not(feature = "tls"))]
    if cfg.tls_cert.is_some() {
        return Err("this build has no TLS support; put a reverse proxy in front instead".into());
    }

    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", cfg.listen))?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "listening on http://{}", cfg.listen);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
        })
        .await
        .map_err(|e| e.to_string())
}

#[cfg(unix)]
fn serve_socket(
    path: &std::path::Path,
    app: axum::Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>, String> {
    use std::os::unix::fs::PermissionsExt;
    // A socket file left behind by a crash would block the bind.
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    let listener =
        tokio::net::UnixListener::bind(path).map_err(|e| format!("cannot bind socket {}: {e}", path.display()))?;
    // Owner and group may publish; the publisher secret is still required.
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660));
    tracing::info!("publishing socket at {}", path.display());
    Ok(tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown.changed().await;
            })
            .await;
    }))
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
