use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Result, bail};
use axum::{
	Json, Router,
	extract::State,
	http::StatusCode,
	response::{IntoResponse, Response},
	routing::{get, post},
};
use parking_lot::Mutex;
use rivetkit_core::{ActorConfig, CoreRegistry, EngineSpawnMode, ServeConfig};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::bridge::{BridgeState, generate_capability_token};
use crate::bundle::ReleaseBundle;
use crate::factory::{WorkerdDispatchTarget, build_workerd_actor_factory};

#[derive(Debug, Clone, Deserialize)]
pub struct AttachPoolRequest {
	pub endpoint: String,
	pub namespace: String,
	pub pool_name: String,
	#[serde(default)]
	pub token: Option<String>,
	#[serde(default = "default_version")]
	pub version: u32,
	pub bundle: ReleaseBundle,
}

fn default_version() -> u32 {
	1
}

#[derive(Debug, Clone, Deserialize)]
pub struct DetachPoolRequest {
	pub namespace: String,
	pub pool_name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PoolSummary {
	pub namespace: String,
	pub pool_name: String,
	pub bundle_sha: String,
	pub version: u32,
	pub actors: Vec<String>,
}

struct RunningPool {
	summary: PoolSummary,
	cancel: CancellationToken,
	task: JoinHandle<()>,
}

/// Manages 0..N concurrent `(namespace, pool)` Envoy connections hosted on one
/// `rivet-workerd-runner` instance.
#[derive(Clone)]
pub struct PoolManager {
	bridge: BridgeState,
	workerd_base_url: String,
	http_client: reqwest::Client,
	pools: Arc<Mutex<BTreeMap<(String, String), RunningPool>>>,
}

impl PoolManager {
	pub fn new(bridge: BridgeState, workerd_base_url: String) -> Self {
		Self {
			bridge,
			workerd_base_url,
			http_client: reqwest::Client::new(),
			pools: Arc::new(Mutex::new(BTreeMap::new())),
		}
	}

	pub fn attach_pool(&self, req: AttachPoolRequest) -> Result<PoolSummary> {
		if req.bundle.actors.is_empty() {
			bail!("cannot attach pool `{}/{}` with empty actors list", req.namespace, req.pool_name);
		}

		let bundle_sha = self.bridge.bundles.put(req.bundle.clone())?;
		let pool_token = generate_capability_token();
		self.bridge
			.register_pool_token(&req.namespace, &req.pool_name, pool_token.clone());

		let target = WorkerdDispatchTarget {
			workerd_base_url: self.workerd_base_url.clone(),
			namespace: req.namespace.clone(),
			pool: req.pool_name.clone(),
			bundle_sha: bundle_sha.clone(),
			pool_token,
			client: self.http_client.clone(),
		};

		let mut registry = CoreRegistry::new();
		for actor_name in &req.bundle.actors {
			let actor_cfg = ActorConfig::default();
			let factory = build_workerd_actor_factory(actor_cfg, self.bridge.clone(), target.clone());
			registry.register(actor_name, factory);
		}

		let serve_cfg = ServeConfig {
			version: req.version,
			endpoint: req.endpoint,
			token: req.token,
			namespace: req.namespace.clone(),
			pool_name: req.pool_name.clone(),
			engine_spawn: EngineSpawnMode::Never,
			..ServeConfig::default()
		};

		let cancel = CancellationToken::new();
		let pool_cancel = cancel.clone();
		let ns_log = req.namespace.clone();
		let pool_log = req.pool_name.clone();

		let task = tokio::spawn(async move {
			tracing::info!(namespace = %ns_log, pool = %pool_log, "starting workerd runner envoy");
			if let Err(err) = registry.serve_with_config(serve_cfg, pool_cancel).await {
				tracing::error!(namespace = %ns_log, pool = %pool_log, ?err, "workerd runner envoy exited with error");
			} else {
				tracing::info!(namespace = %ns_log, pool = %pool_log, "workerd runner envoy drained cleanly");
			}
		});

		let summary = PoolSummary {
			namespace: req.namespace.clone(),
			pool_name: req.pool_name.clone(),
			bundle_sha,
			version: req.version,
			actors: req.bundle.actors,
		};

		let key = (req.namespace, req.pool_name);
		if let Some(previous) = self.pools.lock().insert(
			key,
			RunningPool {
				summary: summary.clone(),
				cancel,
				task,
			},
		) {
			previous.cancel.cancel();
		}

		Ok(summary)
	}

	pub async fn detach_pool(&self, namespace: &str, pool_name: &str) -> bool {
		let key = (namespace.to_owned(), pool_name.to_owned());
		let removed = self.pools.lock().remove(&key);
		self.bridge.remove_pool_token(namespace, pool_name);
		if let Some(running) = removed {
			running.cancel.cancel();
			let _ = running.task.await;
			true
		} else {
			false
		}
	}

	pub fn list_pools(&self) -> Vec<PoolSummary> {
		self.pools
			.lock()
			.values()
			.map(|p| p.summary.clone())
			.collect()
	}

	pub async fn drain_all(&self) {
		let draining: Vec<RunningPool> = {
			let mut guard = self.pools.lock();
			let keys: Vec<_> = guard.keys().cloned().collect();
			keys.into_iter().filter_map(|k| guard.remove(&k)).collect()
		};
		for p in &draining {
			p.cancel.cancel();
			self.bridge
				.remove_pool_token(&p.summary.namespace, &p.summary.pool_name);
		}
		for p in draining {
			let _ = p.task.await;
		}
	}
}

pub fn control_router(manager: PoolManager) -> Router {
	Router::new()
		.route("/health", get(handle_health))
		.route("/pools", get(handle_list_pools))
		.route("/pools/attach", post(handle_attach_pool))
		.route("/pools/detach", post(handle_detach_pool))
		.with_state(manager)
}

async fn handle_health() -> &'static str {
	"ok"
}

async fn handle_list_pools(State(manager): State<PoolManager>) -> Json<Vec<PoolSummary>> {
	Json(manager.list_pools())
}

async fn handle_attach_pool(
	State(manager): State<PoolManager>,
	Json(req): Json<AttachPoolRequest>,
) -> Response {
	match manager.attach_pool(req) {
		Ok(summary) => (StatusCode::OK, Json(summary)).into_response(),
		Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
	}
}

async fn handle_detach_pool(
	State(manager): State<PoolManager>,
	Json(req): Json<DetachPoolRequest>,
) -> Response {
	if manager.detach_pool(&req.namespace, &req.pool_name).await {
		StatusCode::NO_CONTENT.into_response()
	} else {
		StatusCode::NOT_FOUND.into_response()
	}
}
