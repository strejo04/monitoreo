use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use std::sync::Arc;

use crate::k8s::{ClusterReader, MonitorError};
use crate::models::{clamp_tail_lines, is_valid_k8s_name, ApiErrorBody, PodLogsResponse};

const INDEX_HTML: &str = include_str!("static/index.html");

#[derive(Clone)]
pub struct AppState {
    pub reader: Arc<dyn ClusterReader>,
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
    Router::new()
        .route("/", get(index_handler))
        .route("/healthz", get(healthz_handler))
        .route("/api/snapshot", get(snapshot_handler))
        .route("/api/pods/{namespace}/{name}/logs", get(pod_logs_handler))
        .with_state(state)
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
