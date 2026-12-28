use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterSnapshot {
    pub generated_at: DateTime<Utc>,
    pub namespaces: Vec<String>,
    pub nodes: Vec<NodeSummary>,
    pub deployments: Vec<DeploymentSummary>,
    pub pods: Vec<PodSummary>,
    pub service_links: Vec<ServiceLink>,
    pub events: Vec<EventSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeSummary {
    pub name: String,
    pub status: String,
    pub roles: Vec<String>,
    pub kubelet_version: String,
    pub os_image: String,
    pub internal_ip: String,
    pub cpu_capacity: String,
    pub memory_capacity: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeploymentSummary {
    pub namespace: String,
    pub name: String,
    pub ready_replicas: i32,
    pub desired_replicas: i32,
    pub updated_replicas: i32,
    pub available_replicas: i32,
    pub images: Vec<String>,
    pub age_seconds: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PodSummary {
    pub namespace: String,
    pub name: String,
    pub phase: String,
    pub status_reason: String,
    pub ready_containers: usize,
    pub total_containers: usize,
    pub restarts: i32,
    pub node_name: String,
    pub pod_ip: String,
    pub age_seconds: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServiceLink {
    pub namespace: String,
    pub name: String,
    pub kind: String,
    pub service_type: String,
    pub cluster_ip: String,
    pub ports: Vec<String>,
    pub urls: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventSummary {
    pub namespace: String,
    pub involved_object: String,
    pub event_type: String,
    pub reason: String,
    pub message: String,
    pub count: i32,
    pub last_timestamp: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PodLogsResponse {
    pub namespace: String,
    pub pod: String,
    pub tail_lines: i64,
    pub logs: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiErrorBody {
    pub error: String,
}

pub fn is_valid_k8s_name(value: &str) -> bool {
    if value.is_empty() || value.len() > 253 {
        return false;
    }
    let bytes = value.as_bytes();
    let first = bytes[0];
    let last = bytes[bytes.len() - 1];
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return false;
    }
    if !last.is_ascii_lowercase() && !last.is_ascii_digit() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'.')
}

pub fn clamp_tail_lines(requested: Option<i64>) -> i64 {
    requested.unwrap_or(100).clamp(1, 500)
}
