use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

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
	/// Inline release bundle (optional if `bundle_url` is supplied).
	#[serde(default)]
	pub bundle: Option<ReleaseBundle>,
	/// Remote S3/HTTP URL returning a JSON `ReleaseBundle`.
	#[serde(default)]
	pub bundle_url: Option<String>,
	/// Optional expected SHA-256 digest when fetching from `bundle_url`.
	#[serde(default)]
	pub bundle_sha256: Option<String>,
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
	workerd_base_urls: Vec<String>,
	/// Direct loopback client (never uses HTTP_PROXY) for local `workerd` IPC.
	ipc_client: reqwest::Client,
	/// External HTTP client for fetching S3/HTTP release bundles.
	http_client: reqwest::Client,
	pools: Arc<Mutex<BTreeMap<(String, String), RunningPool>>>,
}

impl PoolManager {
	pub fn new(bridge: BridgeState, workerd_base_url: String) -> Self {
		Self::with_shards(bridge, vec![workerd_base_url], Duration::from_secs(30))
	}

	pub fn with_shards(
		bridge: BridgeState,
		workerd_base_urls: Vec<String>,
		request_timeout: Duration,
	) -> Self {
		let ipc_client = reqwest::Client::builder()
			.no_proxy()
			.timeout(request_timeout)
			.build()
			.unwrap_or_else(|_| reqwest::Client::new());
		Self {
			bridge,
			workerd_base_urls,
			ipc_client,
			http_client: reqwest::Client::new(),
			pools: Arc::new(Mutex::new(BTreeMap::new())),
		}
	}

	fn select_workerd_url(&self, namespace: &str, pool_name: &str) -> String {
		let mut hasher = DefaultHasher::new();
		namespace.hash(&mut hasher);
		pool_name.hash(&mut hasher);
		let idx = (hasher.finish() as usize) % self.workerd_base_urls.len().max(1);
		self.workerd_base_urls[idx].clone()
	}

	pub async fn attach_pool(&self, req: AttachPoolRequest) -> Result<PoolSummary> {
		let (bundle_sha, bundle) = match (req.bundle, req.bundle_url) {
			(Some(bundle), _) => {
				let sha = self.bridge.bundles.put(bundle.clone())?;
				(sha, bundle)
			}
			(None, Some(url)) => {
				self.bridge
					.bundles
					.fetch_from_url(&self.http_client, &url, req.bundle_sha256.as_deref())
					.await?
			}
			(None, None) => {
				bail!("attach_pool requires either `bundle` or `bundle_url`");
			}
		};

		if bundle.actors.is_empty() {
			bail!(
				"cannot attach pool `{}/{}` with empty actors list",
				req.namespace,
				req.pool_name
			);
		}

		let pool_token = generate_capability_token();
		self.bridge
			.register_pool_token(&req.namespace, &req.pool_name, pool_token.clone());

		let target = WorkerdDispatchTarget {
			workerd_base_url: self.select_workerd_url(&req.namespace, &req.pool_name),
			namespace: req.namespace.clone(),
			pool: req.pool_name.clone(),
			bundle_sha: bundle_sha.clone(),
			pool_token,
			client: self.ipc_client.clone(),
		};

		let mut registry = CoreRegistry::new();
		for actor_name in &bundle.actors {
			let actor_cfg = ActorConfig {
				has_state: true,
				has_database: true,
				can_hibernate_websocket: rivetkit_core::CanHibernateWebSocket::Bool(true),
				..ActorConfig::default()
			};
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
			actors: bundle.actors,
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

#[derive(Clone)]
struct ControlState {
	manager: PoolManager,
	control_token: Option<Arc<String>>,
}

impl ControlState {
	fn authorize(&self, headers: &axum::http::HeaderMap) -> Result<(), Response> {
		let Some(expected) = &self.control_token else {
			return Ok(());
		};
		let provided = headers
			.get(axum::http::header::AUTHORIZATION)
			.and_then(|v| v.to_str().ok())
			.and_then(|s| s.strip_prefix("Bearer "));
		if provided == Some(expected.as_str()) {
			Ok(())
		} else {
			Err((StatusCode::UNAUTHORIZED, "unauthorized").into_response())
		}
	}
}

pub fn control_router(manager: PoolManager) -> Router {
	control_router_with_auth(manager, None)
}

pub fn control_router_with_auth(manager: PoolManager, control_token: Option<String>) -> Router {
	let state = ControlState {
		manager,
		control_token: control_token.filter(|t| !t.is_empty()).map(Arc::new),
	};
	Router::new()
		.route("/health", get(handle_health))
		.route("/metrics", get(handle_metrics))
		.route("/pools", get(handle_list_pools))
		.route("/pools/attach", post(handle_attach_pool))
		.route("/pools/detach", post(handle_detach_pool))
		.with_state(state)
}

async fn handle_health() -> &'static str {
	"ok"
}

async fn handle_metrics(State(state): State<ControlState>) -> Response {
	let active_pools = state.manager.list_pools().len();
	let active_actors = state.manager.bridge.active_actor_count();
	let cached_bundles = state.manager.bridge.bundles.len();
	let body = crate::metrics::global_metrics().render_prometheus(
		active_pools,
		active_actors,
		cached_bundles,
	);
	(
		StatusCode::OK,
		[(
			axum::http::header::CONTENT_TYPE,
			"text/plain; version=0.0.4; charset=utf-8",
		)],
		body,
	)
		.into_response()
}

async fn handle_list_pools(
	State(state): State<ControlState>,
	headers: axum::http::HeaderMap,
) -> Response {
	if let Err(resp) = state.authorize(&headers) {
		return resp;
	}
	Json(state.manager.list_pools()).into_response()
}

async fn handle_attach_pool(
	State(state): State<ControlState>,
	headers: axum::http::HeaderMap,
	Json(req): Json<AttachPoolRequest>,
) -> Response {
	if let Err(resp) = state.authorize(&headers) {
		return resp;
	}
	match state.manager.attach_pool(req).await {
		Ok(summary) => (StatusCode::OK, Json(summary)).into_response(),
		Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
	}
}

async fn handle_detach_pool(
	State(state): State<ControlState>,
	headers: axum::http::HeaderMap,
	Json(req): Json<DetachPoolRequest>,
) -> Response {
	if let Err(resp) = state.authorize(&headers) {
		return resp;
	}
	if state.manager.detach_pool(&req.namespace, &req.pool_name).await {
		StatusCode::NO_CONTENT.into_response()
	} else {
		StatusCode::NOT_FOUND.into_response()
	}
}
