use async_trait::async_trait;
use chrono::Utc;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Event, Namespace, Node, Pod, Service};
use k8s_openapi::api::networking::v1::Ingress;
use kube::api::{ListParams, LogParams};
use kube::{Api, Client};
use std::collections::BTreeMap;

use crate::models::{
    ClusterSnapshot, DeploymentSummary, EventSummary, NodeSummary, PodSummary, ServiceLink,
};

#[derive(Debug)]
pub enum MonitorError {
    Kubernetes(String),
    InvalidInput(String),
}

impl std::fmt::Display for MonitorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Kubernetes(msg) => write!(f, "Kubernetes API error: {msg}"),
            Self::InvalidInput(msg) => write!(f, "Invalid input: {msg}"),
        }
    }
}

impl std::error::Error for MonitorError {}

#[async_trait]
pub trait ClusterReader: Send + Sync {
    async fn snapshot(&self, namespace: Option<&str>) -> Result<ClusterSnapshot, MonitorError>;
    async fn pod_logs(
        &self,
        namespace: &str,
        pod_name: &str,
        tail_lines: i64,
    ) -> Result<String, MonitorError>;
}

pub struct LiveK8sClient {
    client: Client,
    node_ip_fallback: String,
}

impl LiveK8sClient {
    pub async fn try_default(node_ip_fallback: String) -> Result<Self, MonitorError> {
        let client = Client::try_default()
            .await
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?;
        Ok(Self {
            client,
            node_ip_fallback,
        })
    }
}

#[async_trait]
impl ClusterReader for LiveK8sClient {
    async fn snapshot(&self, namespace: Option<&str>) -> Result<ClusterSnapshot, MonitorError> {
        let lp = ListParams::default();

        let ns_api: Api<Namespace> = Api::all(self.client.clone());
        let node_api: Api<Node> = Api::all(self.client.clone());
        let deploy_api: Api<Deployment> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };
        let pod_api: Api<Pod> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };
        let svc_api: Api<Service> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };
        let ing_api: Api<Ingress> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };
        let evt_api: Api<Event> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };

        let (ns_res, node_res, deploy_res, pod_res, svc_res, ing_res, evt_res) = tokio::join!(
            ns_api.list(&lp),
            node_api.list(&lp),
            deploy_api.list(&lp),
            pod_api.list(&lp),
            svc_api.list(&lp),
            ing_api.list(&lp),
            evt_api.list(&lp),
        );

        let namespaces = ns_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
            .into_iter()
            .filter_map(|ns| ns.metadata.name)
            .collect::<Vec<_>>();

        let nodes = node_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
            .into_iter()
            .map(map_node)
            .collect::<Vec<_>>();

        let primary_node_ip = nodes
            .first()
            .map(|n| n.internal_ip.clone())
            .filter(|ip| !ip.is_empty() && ip != "unknown")
            .unwrap_or_else(|| self.node_ip_fallback.clone());

        let now = Utc::now();

        let deployments = deploy_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
            .into_iter()
            .map(|d| map_deployment(d, now))
            .collect::<Vec<_>>();

        let pods = pod_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
            .into_iter()
            .map(|p| map_pod(p, now))
            .collect::<Vec<_>>();

        let mut service_links = Vec::new();
        for ing in ing_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
        {
            service_links.push(map_ingress(ing));
        }
        for svc in svc_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
        {
            service_links.push(map_service(svc, &primary_node_ip));
        }

        let mut events = evt_res
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))?
            .items
            .into_iter()
            .map(map_event)
            .collect::<Vec<_>>();

        events.sort_by(|a, b| b.last_timestamp.cmp(&a.last_timestamp));
        events.truncate(30);

        Ok(ClusterSnapshot {
            generated_at: now,
            namespaces,
            nodes,
            deployments,
            pods,
            service_links,
            events,
        })
    }

    async fn pod_logs(
        &self,
        namespace: &str,
        pod_name: &str,
        tail_lines: i64,
    ) -> Result<String, MonitorError> {
        let pod_api: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
        let params = LogParams {
            tail_lines: Some(tail_lines),
            timestamps: true,
            ..Default::default()
        };
        pod_api
            .logs(pod_name, &params)
            .await
            .map_err(|e| MonitorError::Kubernetes(e.to_string()))
    }
}

fn map_node(node: Node) -> NodeSummary {
    let name = node.metadata.name.unwrap_or_else(|| "unknown".to_string());
    let labels = node.metadata.labels.unwrap_or_default();
    let roles = extract_node_roles(&labels);
    let status_obj = node.status.unwrap_or_default();

    let ready = status_obj
        .conditions
        .unwrap_or_default()
        .into_iter()
        .find(|c| c.type_ == "Ready")
        .map(|c| {
            if c.status == "True" {
                "Ready".to_string()
            } else {
                "NotReady".to_string()
            }
        })
        .unwrap_or_else(|| "Unknown".to_string());

    let internal_ip = status_obj
        .addresses
        .unwrap_or_default()
        .into_iter()
        .find(|a| a.type_ == "InternalIP")
        .map(|a| a.address)
        .unwrap_or_else(|| "unknown".to_string());

    let node_info = status_obj.node_info.unwrap_or_default();
    let capacity = status_obj.capacity.unwrap_or_default();
    let cpu_capacity = capacity
        .get("cpu")
        .map(|q| q.0.clone())
        .unwrap_or_else(|| "-".to_string());
    let memory_capacity = capacity
        .get("memory")
        .map(|q| q.0.clone())
        .unwrap_or_else(|| "-".to_string());

    NodeSummary {
        name,
        status: ready,
        roles,
        kubelet_version: node_info.kubelet_version,
        os_image: node_info.os_image,
        internal_ip,
        cpu_capacity,
        memory_capacity,
    }
}

fn extract_node_roles(labels: &BTreeMap<String, String>) -> Vec<String> {
    let mut roles = labels
        .keys()
        .filter_map(|k| k.strip_prefix("node-role.kubernetes.io/"))
        .filter(|r| !r.is_empty())
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    if roles.is_empty() {
        roles.push("worker".to_string());
    }
    roles
}

fn map_deployment(deploy: Deployment, now: chrono::DateTime<Utc>) -> DeploymentSummary {
    let namespace = deploy
        .metadata
        .namespace
        .unwrap_or_else(|| "default".to_string());
    let name = deploy.metadata.name.unwrap_or_else(|| "unknown".to_string());
    let age_seconds = deploy
        .metadata
        .creation_timestamp
        .map(|ts| (now - ts.0).num_seconds().max(0))
        .unwrap_or(0);

    let spec = deploy.spec.unwrap_or_default();
    let desired_replicas = spec.replicas.unwrap_or(1);
    let images = spec
        .template
        .spec
        .map(|ps| {
            ps.containers
                .into_iter()
                .filter_map(|c| c.image)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let status = deploy.status.unwrap_or_default();
    DeploymentSummary {
        namespace,
        name,
        ready_replicas: status.ready_replicas.unwrap_or(0),
        desired_replicas,
        updated_replicas: status.updated_replicas.unwrap_or(0),
        available_replicas: status.available_replicas.unwrap_or(0),
        images,
        age_seconds,
    }
}

fn map_pod(pod: Pod, now: chrono::DateTime<Utc>) -> PodSummary {
    let namespace = pod
        .metadata
        .namespace
        .unwrap_or_else(|| "default".to_string());
    let name = pod.metadata.name.unwrap_or_else(|| "unknown".to_string());
    let age_seconds = pod
        .metadata
        .creation_timestamp
        .map(|ts| (now - ts.0).num_seconds().max(0))
        .unwrap_or(0);

    let node_name = pod
        .spec
        .and_then(|s| s.node_name)
        .unwrap_or_else(|| "-".to_string());

    let status = pod.status.unwrap_or_default();
    let phase = status.phase.unwrap_or_else(|| "Unknown".to_string());
    let pod_ip = status.pod_ip.unwrap_or_else(|| "-".to_string());
    let container_statuses = status.container_statuses.unwrap_or_default();

    let total_containers = container_statuses.len();
    let ready_containers = container_statuses.iter().filter(|c| c.ready).count();
    let restarts = container_statuses.iter().map(|c| c.restart_count).sum();

    let status_reason = container_statuses
        .iter()
        .find_map(|c| {
            c.state.as_ref().and_then(|st| {
                st.waiting
                    .as_ref()
                    .and_then(|w| w.reason.clone())
                    .or_else(|| st.terminated.as_ref().and_then(|t| t.reason.clone()))
            })
        })
        .unwrap_or_else(|| phase.clone());

    PodSummary {
        namespace,
        name,
        phase,
        status_reason,
        ready_containers,
        total_containers,
        restarts,
        node_name,
        pod_ip,
        age_seconds,
    }
}

fn map_service(svc: Service, node_ip: &str) -> ServiceLink {
    let namespace = svc
        .metadata
        .namespace
        .unwrap_or_else(|| "default".to_string());
    let name = svc.metadata.name.unwrap_or_else(|| "unknown".to_string());
    let spec = svc.spec.unwrap_or_default();
    let service_type = spec.type_.unwrap_or_else(|| "ClusterIP".to_string());
    let cluster_ip = spec.cluster_ip.unwrap_or_else(|| "-".to_string());

    let mut ports = Vec::new();
    let mut urls = Vec::new();
    for p in spec.ports.unwrap_or_default() {
        let proto = p.protocol.unwrap_or_else(|| "TCP".to_string());
        if let Some(np) = p.node_port {
            ports.push(format!("{}:{}/{}", p.port, np, proto));
            if !node_ip.is_empty() && proto.eq_ignore_ascii_case("TCP") {
                let scheme = if p.port == 443 { "https" } else { "http" };
                urls.push(format!("{scheme}://{node_ip}:{np}"));
            }
        } else {
            ports.push(format!("{}/{}", p.port, proto));
        }
    }

    ServiceLink {
        namespace,
        name,
        kind: "Service".to_string(),
        service_type,
        cluster_ip,
        ports,
        urls,
    }
}

fn map_ingress(ing: Ingress) -> ServiceLink {
    let namespace = ing
        .metadata
        .namespace
        .unwrap_or_else(|| "default".to_string());
    let name = ing.metadata.name.unwrap_or_else(|| "unknown".to_string());
    let spec = ing.spec.unwrap_or_default();
    let has_tls = spec.tls.as_ref().map(|t| !t.is_empty()).unwrap_or(false);
    let scheme = if has_tls { "https" } else { "http" };

    let mut urls = Vec::new();
    for rule in spec.rules.unwrap_or_default() {
        if let Some(host) = rule.host {
            let paths = rule
                .http
                .map(|h| h.paths)
                .unwrap_or_default();
            if paths.is_empty() {
                urls.push(format!("{scheme}://{host}"));
            } else {
                for p in paths {
                    let path = p.path.unwrap_or_else(|| "/".to_string());
                    urls.push(format!("{scheme}://{host}{path}"));
                }
            }
        }
    }

    ServiceLink {
        namespace,
        name,
        kind: "Ingress".to_string(),
        service_type: if has_tls { "HTTPS" } else { "HTTP" }.to_string(),
        cluster_ip: "-".to_string(),
        ports: vec![if has_tls { "443/TCP" } else { "80/TCP" }.to_string()],
        urls,
    }
}

fn map_event(evt: Event) -> EventSummary {
    let namespace = evt
        .metadata
        .namespace
        .unwrap_or_else(|| "default".to_string());
    let kind = evt.involved_object.kind.unwrap_or_default();
    let obj_name = evt.involved_object.name.unwrap_or_default();
    let involved_object = if kind.is_empty() {
        obj_name
    } else {
        format!("{kind}/{obj_name}")
    };

    let last_timestamp = evt
        .last_timestamp
        .map(|t| t.0)
        .or_else(|| evt.event_time.map(|t| t.0));

    EventSummary {
        namespace,
        involved_object,
        event_type: evt.type_.unwrap_or_else(|| "Normal".to_string()),
        reason: evt.reason.unwrap_or_else(|| "-".to_string()),
        message: evt.message.unwrap_or_default(),
        count: evt.count.unwrap_or(1),
        last_timestamp,
    }
}
