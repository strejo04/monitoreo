use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use monitor_kubernetes::k8s::LiveK8sClient;
use monitor_kubernetes::routes::{build_router, AppState, BasicAuthConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .json()
        .init();

    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);

    let basic_auth = load_basic_auth()?;
    let auth_enabled = basic_auth.is_some();

    let node_ip = env::var("NODE_IP").unwrap_or_default();
    let client = LiveK8sClient::try_default(node_ip).await?;
    let state = AppState {
        reader: Arc::new(client),
        basic_auth,
    };

    let app = build_router(state);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!(%addr, auth_enabled, "monitor-kubernetes listening");

    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

fn load_basic_auth() -> Result<Option<BasicAuthConfig>, Box<dyn std::error::Error>> {
    let user = env::var("BASIC_AUTH_USER").ok().filter(|v| !v.is_empty());
    let pass = env::var("BASIC_AUTH_PASS").ok().filter(|v| !v.is_empty());
    let allow_unauthenticated = env::var("ALLOW_UNAUTHENTICATED")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    match (user, pass) {
        (Some(username), Some(password)) => {
            if password.len() < 8 {
                return Err("BASIC_AUTH_PASS must be at least 8 characters long".into());
            }
            Ok(Some(BasicAuthConfig { username, password }))
        }
        (None, None) if allow_unauthenticated => Ok(None),
        _ => Err(
            "BASIC_AUTH_USER and BASIC_AUTH_PASS must both be set (or set ALLOW_UNAUTHENTICATED=true for local dev)"
                .into(),
        ),
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
