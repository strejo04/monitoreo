use axum::extract::{Path, Query, Request, State};
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_SECURITY_POLICY, REFERRER_POLICY, WWW_AUTHENTICATE,
    X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::Deserialize;
use std::sync::Arc;

use crate::k8s::{ClusterReader, MonitorError};
use crate::models::{clamp_tail_lines, is_valid_k8s_name, ApiErrorBody, PodLogsResponse};

const INDEX_HTML: &str = include_str!("static/index.html");

#[derive(Clone, Debug)]
pub struct BasicAuthConfig {
    pub username: String,
    pub password: String,
}

#[derive(Clone)]
pub struct AppState {
    pub reader: Arc<dyn ClusterReader>,
    pub basic_auth: Option<BasicAuthConfig>,
}

#[derive(Debug, Deserialize)]
pub struct SnapshotQuery {
    pub namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LogsQuery {
    pub tail: Option<i64>,
}

pub fn build_router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/", get(index_handler))
        .route("/api/snapshot", get(snapshot_handler))
        .route("/api/pods/{namespace}/{name}/logs", get(pod_logs_handler))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            basic_auth_middleware,
        ));

    Router::new()
        .route("/healthz", get(healthz_handler))
        .merge(protected)
        .layer(middleware::from_fn(security_headers_middleware))
        .with_state(state)
}

async fn security_headers_middleware(req: Request, next: Next) -> Response {
    let is_api = req.uri().path().starts_with("/api/");
    let mut res = next.run(req).await;
    let headers = res.headers_mut();
    headers.insert(
        X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; object-src 'none'; frame-ancestors 'none'",
        ),
    );
    if is_api {
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    res
}

async fn basic_auth_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let Some(expected) = &state.basic_auth else {
        return next.run(req).await;
    };

    let authorized = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(|encoded| BASE64.decode(encoded.trim()).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|decoded| {
            decoded
                .split_once(':')
                .map(|(u, p)| (u.to_string(), p.to_string()))
        })
        .map(|(user, pass)| {
            constant_time_eq(user.as_bytes(), expected.username.as_bytes())
                && constant_time_eq(pass.as_bytes(), expected.password.as_bytes())
        })
        .unwrap_or(false);

    if authorized {
        return next.run(req).await;
    }

    let mut res = (
        StatusCode::UNAUTHORIZED,
        Json(ApiErrorBody {
            error: "Authentication required".to_string(),
        }),
    )
        .into_response();
    res.headers_mut().insert(
        WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"Kubernetes VPS Monitor\""),
    );
    res
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn index_handler() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn healthz_handler() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn snapshot_handler(
    State(state): State<AppState>,
    Query(query): Query<SnapshotQuery>,
) -> Response {
    let ns_filter = match query.namespace.as_deref().map(str::trim) {
        None | Some("") | Some("all") => None,
        Some(ns) if is_valid_k8s_name(ns) => Some(ns),
        Some(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiErrorBody {
                    error: "Invalid namespace parameter".to_string(),
                }),
            )
                .into_response();
        }
    };

    match state.reader.snapshot(ns_filter).await {
        Ok(snapshot) => (StatusCode::OK, Json(snapshot)).into_response(),
        Err(err) => error_response(err),
    }
}

async fn pod_logs_handler(
    State(state): State<AppState>,
    Path((namespace, name)): Path<(String, String)>,
    Query(query): Query<LogsQuery>,
) -> Response {
    if !is_valid_k8s_name(&namespace) || !is_valid_k8s_name(&name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorBody {
                error: "Invalid namespace or pod name".to_string(),
            }),
        )
            .into_response();
    }

    let tail_lines = clamp_tail_lines(query.tail);
    match state.reader.pod_logs(&namespace, &name, tail_lines).await {
        Ok(logs) => (
            StatusCode::OK,
            Json(PodLogsResponse {
                namespace,
                pod: name,
                tail_lines,
                logs,
            }),
        )
            .into_response(),
        Err(err) => error_response(err),
    }
}

fn error_response(err: MonitorError) -> Response {
    tracing::error!(error = %err, "request failed");
    match err {
        MonitorError::InvalidInput(msg) => (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorBody { error: msg }),
        )
            .into_response(),
        MonitorError::Kubernetes(_) => (
            StatusCode::BAD_GATEWAY,
            Json(ApiErrorBody {
                error: "Unable to query Kubernetes API".to_string(),
            }),
        )
            .into_response(),
    }
}
