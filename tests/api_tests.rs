use async_trait::async_trait;
use axum::body::Body;
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_SECURITY_POLICY, WWW_AUTHENTICATE,
    X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use axum::http::{Request, StatusCode};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use chrono::Utc;
use http_body_util::BodyExt;
use std::sync::Arc;
use tower::ServiceExt;

use monitor_kubernetes::k8s::{ClusterReader, MonitorError};
use monitor_kubernetes::models::{
    clamp_tail_lines, is_valid_k8s_name, ClusterSnapshot, DeploymentSummary, NodeSummary,
    PodLogsResponse, PodSummary, ServiceLink,
};
use monitor_kubernetes::routes::{build_router, AppState, BasicAuthConfig};

struct MockClusterReader {
    fail: bool,
}

#[async_trait]
impl ClusterReader for MockClusterReader {
    async fn snapshot(&self, namespace: Option<&str>) -> Result<ClusterSnapshot, MonitorError> {
        if self.fail {
            return Err(MonitorError::Kubernetes("apiserver unreachable".to_string()));
        }
        let target_ns = namespace.unwrap_or("default").to_string();
        Ok(ClusterSnapshot {
            generated_at: Utc::now(),
            namespaces: vec!["default".to_string(), "kube-system".to_string()],
            nodes: vec![NodeSummary {
                name: "comuna-srv".to_string(),
                status: "Ready".to_string(),
                roles: vec!["control-plane".to_string()],
                kubelet_version: "v1.32.13".to_string(),
                os_image: "Debian GNU/Linux 13 (trixie)".to_string(),
                internal_ip: "192.168.65.130".to_string(),
                cpu_capacity: "4".to_string(),
                memory_capacity: "16Gi".to_string(),
            }],
            deployments: vec![DeploymentSummary {
                namespace: target_ns.clone(),
                name: "demo-app".to_string(),
                ready_replicas: 1,
                desired_replicas: 1,
                updated_replicas: 1,
                available_replicas: 1,
                images: vec!["nginx:1.27".to_string()],
                age_seconds: 120,
            }],
            pods: vec![PodSummary {
                namespace: target_ns.clone(),
                name: "demo-app-123".to_string(),
                phase: "Running".to_string(),
                status_reason: "Running".to_string(),
                ready_containers: 1,
                total_containers: 1,
                restarts: 0,
                node_name: "comuna-srv".to_string(),
                pod_ip: "10.244.0.10".to_string(),
                age_seconds: 120,
            }],
            service_links: vec![ServiceLink {
                namespace: target_ns,
                name: "demo-app-svc".to_string(),
                kind: "Service".to_string(),
                service_type: "NodePort".to_string(),
                cluster_ip: "10.96.10.1".to_string(),
                ports: vec!["80:30080/TCP".to_string()],
                urls: vec!["http://192.168.65.130:30080".to_string()],
            }],
            events: vec![],
        })
    }

    async fn pod_logs(
        &self,
        namespace: &str,
        pod_name: &str,
        tail_lines: i64,
    ) -> Result<String, MonitorError> {
        if self.fail {
            return Err(MonitorError::Kubernetes("forbidden".to_string()));
        }
        Ok(format!("logs for {namespace}/{pod_name} (tail={tail_lines})"))
    }
}

fn app_with_mock(fail: bool) -> axum::Router {
    build_router(AppState {
        reader: Arc::new(MockClusterReader { fail }),
        basic_auth: None,
    })
}

fn app_with_auth() -> axum::Router {
    build_router(AppState {
        reader: Arc::new(MockClusterReader { fail: false }),
        basic_auth: Some(BasicAuthConfig {
            username: "admin".to_string(),
            password: "super-secure-pass".to_string(),
        }),
    })
}

fn basic_header(user: &str, pass: &str) -> String {
    format!("Basic {}", BASE64.encode(format!("{user}:{pass}")))
}

#[test]
fn validates_k8s_names_strictly() {
    assert!(is_valid_k8s_name("kube-system"));
    assert!(is_valid_k8s_name("demo.app-01"));
    assert!(!is_valid_k8s_name(""));
    assert!(!is_valid_k8s_name("-invalid"));
    assert!(!is_valid_k8s_name("InvalidCaps"));
    assert!(!is_valid_k8s_name("../etc/passwd"));
}

#[test]
fn clamps_tail_lines_within_bounds() {
    assert_eq!(clamp_tail_lines(None), 100);
    assert_eq!(clamp_tail_lines(Some(0)), 1);
    assert_eq!(clamp_tail_lines(Some(-50)), 1);
    assert_eq!(clamp_tail_lines(Some(250)), 250);
    assert_eq!(clamp_tail_lines(Some(99999)), 500);
}

#[tokio::test]
async fn healthz_returns_ok_without_auth() {
    let res = app_with_auth()
        .oneshot(Request::builder().uri("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get(X_FRAME_OPTIONS).unwrap(), "DENY");
    assert_eq!(res.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
    assert!(res.headers().contains_key(CONTENT_SECURITY_POLICY));
}

#[tokio::test]
async fn protected_routes_require_basic_auth() {
    let res = app_with_auth()
        .oneshot(
            Request::builder()
                .uri("/api/snapshot")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    assert!(res.headers().contains_key(WWW_AUTHENTICATE));
}

#[tokio::test]
async fn protected_routes_reject_wrong_credentials() {
    let res = app_with_auth()
        .oneshot(
            Request::builder()
                .uri("/api/snapshot")
                .header(AUTHORIZATION, basic_header("admin", "wrong-pass"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn protected_routes_accept_valid_credentials_and_set_no_store() {
    let res = app_with_auth()
        .oneshot(
            Request::builder()
                .uri("/api/snapshot")
                .header(AUTHORIZATION, basic_header("admin", "super-secure-pass"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get(CACHE_CONTROL).unwrap(), "no-store");
}

#[tokio::test]
async fn index_serves_html_dashboard() {
    let res = app_with_mock(false)
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let html = String::from_utf8(body.to_vec()).unwrap();
    assert!(html.contains("Kubernetes VPS Monitor"));
}

#[tokio::test]
async fn snapshot_returns_cluster_data() {
    let res = app_with_mock(false)
        .oneshot(
            Request::builder()
                .uri("/api/snapshot?namespace=default")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let snapshot: ClusterSnapshot = serde_json::from_slice(&body).unwrap();
    assert_eq!(snapshot.nodes[0].name, "comuna-srv");
    assert_eq!(snapshot.deployments[0].name, "demo-app");
}

#[tokio::test]
async fn snapshot_rejects_invalid_namespace() {
    let res = app_with_mock(false)
        .oneshot(
            Request::builder()
                .uri("/api/snapshot?namespace=INVALID_NS!")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn pod_logs_clamps_tail_and_returns_logs() {
    let res = app_with_mock(false)
        .oneshot(
            Request::builder()
                .uri("/api/pods/default/demo-app-123/logs?tail=9999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let payload: PodLogsResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload.tail_lines, 500);
    assert!(payload.logs.contains("default/demo-app-123"));
}

#[tokio::test]
async fn upstream_error_is_scrubbed_as_bad_gateway() {
    let res = app_with_mock(true)
        .oneshot(
            Request::builder()
                .uri("/api/snapshot")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(!text.contains("apiserver unreachable"));
}
