use clap::Parser;
use grav_sync_hub::config::{self, Config};
use grav_sync_hub::hub::Hub;
use grav_sync_hub::server::{self, AppState};
use grav_sync_hub::spawn_sweeper;
use std::process::ExitCode;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;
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
    let result = runtime.block_on(run(cfg));
    // Connections cut at the shutdown deadline must not hold up the exit.
    runtime.shutdown_timeout(Duration::from_secs(1));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            eprintln!("grav-sync-hub: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cfg: Config) -> Result<(), String> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let hub = Hub::new(&cfg);
    spawn_sweeper(hub.clone(), shutdown_rx.clone());
    let state = AppState::new(&cfg, hub.clone());

    // Bind every listener and load the certificate before serving anything,
    // so a taken port, a bad socket path or an unreadable certificate stops
    // startup with an error instead of leaving a process that serves nothing.
    let mut listeners: JoinSet<Result<(), String>> = JoinSet::new();
    #[cfg(unix)]
    if let Some(path) = &cfg.socket {
        let listener = bind_socket(path)?;
        let app = server::socket_router(state.clone(), &cfg);
        let mut shutdown = shutdown_rx.clone();
        listeners.spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown.changed().await;
                })
                .await
                .map_err(|e| format!("socket listener failed: {e}"))
        });
    }
    #[cfg(not(unix))]
    if cfg.socket.is_some() {
        return Err("--socket needs a Unix platform".into());
    }
    let tcp = bind_tcp(&cfg).await?;
    listeners.spawn(serve_tcp(tcp, server::router(state, &cfg), shutdown_rx.clone(), cfg.shutdown_grace()));

    // Run until a signal, or until a listener stops on its own, which is a failure.
    tokio::select! {
        done = listeners.join_next() => {
            let reason = match done {
                Some(Ok(Err(e))) => e,
                Some(Err(e)) => format!("listener task failed: {e}"),
                _ => "listener stopped unexpectedly".to_string(),
            };
            remove_socket(&cfg);
            return Err(reason);
        }
        r = wait_for_signal() => r?,
    }

    tracing::info!("shutting down");
    // Every stream watches this signal on its own, so a full queue can't hold it up.
    hub.close_streams();
    let _ = shutdown_tx.send(true);
    let deadline = tokio::time::sleep(cfg.shutdown_grace());
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            next = listeners.join_next() => match next {
                None => break,
                Some(Ok(Err(e))) => tracing::warn!("{e}"),
                Some(_) => {}
            },
            _ = &mut deadline => {
                // A client that stopped reading can keep a connection open
                // forever; don't wait for it.
                tracing::warn!("connections still open after {}s; closing them", cfg.shutdown_grace);
                listeners.abort_all();
                break;
            }
        }
    }
    remove_socket(&cfg);
    Ok(())
}

fn remove_socket(cfg: &Config) {
    #[cfg(unix)]
    if let Some(path) = &cfg.socket {
        let _ = std::fs::remove_file(path);
    }
    #[cfg(not(unix))]
    let _ = cfg;
}

enum Tcp {
    Plain(tokio::net::TcpListener),
    #[cfg(feature = "tls")]
    Tls(std::net::TcpListener, axum_server::tls_rustls::RustlsConfig),
}

async fn bind_tcp(cfg: &Config) -> Result<Tcp, String> {
    #[cfg(feature = "tls")]
    if let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) {
        let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
            .await
            .map_err(|e| format!("cannot load TLS certificate: {e}"))?;
        let listener =
            std::net::TcpListener::bind(cfg.listen).map_err(|e| format!("cannot listen on {}: {e}", cfg.listen))?;
        tracing::info!(version = env!("CARGO_PKG_VERSION"), "listening on https://{}", cfg.listen);
        return Ok(Tcp::Tls(listener, tls));
    }
    #[cfg(not(feature = "tls"))]
    if cfg.tls_cert.is_some() {
        return Err("this build has no TLS support; put a reverse proxy in front instead".into());
    }
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", cfg.listen))?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "listening on http://{}", cfg.listen);
    Ok(Tcp::Plain(listener))
}

async fn serve_tcp(
    tcp: Tcp,
    app: axum::Router,
    mut shutdown: watch::Receiver<bool>,
    #[allow(unused_variables)] grace: Duration,
) -> Result<(), String> {
    match tcp {
        #[cfg(feature = "tls")]
        Tcp::Tls(listener, tls) => {
            let handle = axum_server::Handle::new();
            let h = handle.clone();
            tokio::spawn(async move {
                let _ = shutdown.changed().await;
                h.graceful_shutdown(Some(grace));
            });
            axum_server::from_tcp_rustls(listener, tls)
                .map_err(|e| format!("cannot serve TLS: {e}"))?
                .handle(handle)
                .serve(app.into_make_service())
                .await
                .map_err(|e| format!("TLS listener failed: {e}"))
        }
        Tcp::Plain(listener) => axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown.changed().await;
            })
            .await
            .map_err(|e| format!("listener failed: {e}")),
    }
}

#[cfg(unix)]
fn bind_socket(path: &std::path::Path) -> Result<tokio::net::UnixListener, String> {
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
    Ok(listener)
}

async fn wait_for_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).map_err(|e| format!("cannot handle SIGTERM: {e}"))?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    Ok(())
}
