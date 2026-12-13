use std::sync::Arc;

use axum::{
	Json, Router,
	extract::{Path, State},
	http::{HeaderMap, StatusCode},
	response::{IntoResponse, Response},
	routing::{get, post},
};
use base64::Engine as _;
use rand::RngCore;
use rivetkit_core::{
	ActorContext, ConnHandle, WebSocket as CoreWebSocket, WsMessage,
	sqlite::{BindParam, ColumnValue, SqliteBatchStatement},
};
use scc::HashMap as SccHashMap;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::bundle::BundleStore;

pub const HEADER_CAPABILITY_TOKEN: &str = "x-rivet-capability-token";
pub const HEADER_POOL_TOKEN: &str = "x-rivet-pool-token";
pub const HEADER_NAMESPACE: &str = "x-rivet-namespace";
pub const HEADER_POOL: &str = "x-rivet-pool";

/// Generates a 32-byte cryptographically random hex capability token.
pub fn generate_capability_token() -> String {
	let mut buf = [0u8; 32];
	rand::thread_rng().fill_bytes(&mut buf);
	hex::encode(buf)
}

fn ct_eq(a: &str, b: &str) -> bool {
	if a.len() != b.len() {
		return false;
	}
	bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

#[derive(Clone)]
pub struct ActorBridgeEntry {
	pub ctx: ActorContext,
	pub capability_token: String,
	pub namespace: String,
	pub pool: String,
	pub connections: Arc<SccHashMap<String, ConnHandle>>,
	pub websockets: Arc<SccHashMap<String, CoreWebSocket>>,
}

impl ActorBridgeEntry {
	pub fn new(
		ctx: ActorContext,
		capability_token: String,
		namespace: String,
		pool: String,
	) -> Self {
		Self {
			ctx,
			capability_token,
			namespace,
			pool,
			connections: Arc::new(SccHashMap::new()),
			websockets: Arc::new(SccHashMap::new()),
		}
	}
}

/// Shared state for the local `HOST_BRIDGE` Axum server called by `workerd` isolates.
#[derive(Clone)]
pub struct BridgeState {
	pub bundles: Arc<BundleStore>,
	/// Active actor contexts keyed by `actor_id`.
	pub actors: Arc<SccHashMap<String, ActorBridgeEntry>>,
	/// Active pool capability tokens keyed by `(namespace, pool)`.
	pub pool_tokens: Arc<SccHashMap<(String, String), String>>,
}

impl BridgeState {
	pub fn new(bundles: Arc<BundleStore>) -> Self {
		Self {
			bundles,
			actors: Arc::new(SccHashMap::new()),
			pool_tokens: Arc::new(SccHashMap::new()),
		}
	}

	pub fn register_pool_token(&self, namespace: &str, pool: &str, token: String) {
		let key = (namespace.to_owned(), pool.to_owned());
		let _ = self.pool_tokens.remove_sync(&key);
		let _ = self.pool_tokens.insert_sync(key, token);
	}

	pub fn remove_pool_token(&self, namespace: &str, pool: &str) {
		let _ = self
			.pool_tokens
			.remove_sync(&(namespace.to_owned(), pool.to_owned()));
	}

	pub fn register_actor(&self, actor_id: String, entry: ActorBridgeEntry) {
		let _ = self.actors.remove_sync(&actor_id);
		let _ = self.actors.insert_sync(actor_id, entry);
	}

	pub fn remove_actor(&self, actor_id: &str) {
		let _ = self.actors.remove_sync(actor_id);
	}

	pub fn active_actor_count(&self) -> usize {
		self.actors.len()
	}

	fn authorize_actor_entry(
		&self,
		actor_id: &str,
		headers: &HeaderMap,
	) -> Result<ActorBridgeEntry, Response> {
		let Some(provided) = headers
			.get(HEADER_CAPABILITY_TOKEN)
			.and_then(|v| v.to_str().ok())
		else {
			return Err((StatusCode::UNAUTHORIZED, "missing capability token").into_response());
		};

		let Some(entry) = self.actors.read_sync(actor_id, |_, v| v.clone()) else {
			return Err((StatusCode::NOT_FOUND, "actor not registered").into_response());
		};

		if !ct_eq(&entry.capability_token, provided) {
			return Err((StatusCode::FORBIDDEN, "invalid capability token").into_response());
		}

		Ok(entry)
	}

	fn authorize_actor(&self, actor_id: &str, headers: &HeaderMap) -> Result<ActorContext, Response> {
		self.authorize_actor_entry(actor_id, headers).map(|e| e.ctx)
	}

	fn authorize_pool(&self, headers: &HeaderMap) -> Result<(), Response> {
		let Some(provided) = headers.get(HEADER_POOL_TOKEN).and_then(|v| v.to_str().ok()) else {
			return Err((StatusCode::UNAUTHORIZED, "missing pool token").into_response());
		};
		let namespace = headers
			.get(HEADER_NAMESPACE)
			.and_then(|v| v.to_str().ok())
			.unwrap_or("");
		let pool = headers
			.get(HEADER_POOL)
			.and_then(|v| v.to_str().ok())
			.unwrap_or("");

		let key = (namespace.to_owned(), pool.to_owned());
		let Some(expected) = self.pool_tokens.read_sync(&key, |_, v| v.clone()) else {
			return Err((StatusCode::FORBIDDEN, "unknown pool").into_response());
		};

		if !ct_eq(&expected, provided) {
			return Err((StatusCode::FORBIDDEN, "invalid pool token").into_response());
		}

		Ok(())
	}
}

pub fn bridge_router(state: BridgeState) -> Router {
	Router::new()
		.route("/bridge/bundles/{sha}", get(handle_get_bundle))
		.route("/bridge/actor/{actor_id}/sql/execute", post(handle_sql_execute))
		.route("/bridge/actor/{actor_id}/sql/query", post(handle_sql_query))
		.route("/bridge/actor/{actor_id}/sql/batch", post(handle_sql_batch))
		.route("/bridge/actor/{actor_id}/kv/get", post(handle_kv_get))
		.route("/bridge/actor/{actor_id}/kv/put", post(handle_kv_put))
		.route("/bridge/actor/{actor_id}/kv/delete", post(handle_kv_delete))
		.route("/bridge/actor/{actor_id}/kv/list", post(handle_kv_list))
		.route("/bridge/actor/{actor_id}/alarm", post(handle_set_alarm))
		.route("/bridge/actor/{actor_id}/schedule/after", post(handle_schedule_after))
		.route("/bridge/actor/{actor_id}/schedule/at", post(handle_schedule_at))
		.route("/bridge/actor/{actor_id}/schedule/cancel", post(handle_schedule_cancel))
		.route("/bridge/actor/{actor_id}/queue/send", post(handle_queue_send))
		.route("/bridge/actor/{actor_id}/queue/next", post(handle_queue_next))
		.route("/bridge/actor/{actor_id}/sleep", post(handle_sleep))
		.route("/bridge/actor/{actor_id}/destroy", post(handle_destroy))
		.route("/bridge/actor/{actor_id}/broadcast", post(handle_broadcast))
		.route("/bridge/actor/{actor_id}/conn/{conn_id}/send", post(handle_conn_send))
		.route(
			"/bridge/actor/{actor_id}/conn/{conn_id}/disconnect",
			post(handle_conn_disconnect),
		)
		.route("/bridge/actor/{actor_id}/ws/{conn_id}/send", post(handle_ws_send))
		.route("/bridge/actor/{actor_id}/ws/{conn_id}/close", post(handle_ws_close))
		.route("/bridge/outbound", post(handle_outbound_proxy))
		.with_state(state)
}

#[derive(Deserialize)]
struct OutboundProxyRequest {
	url: String,
	#[serde(default = "default_get_method")]
	method: String,
	#[serde(default)]
	headers: std::collections::BTreeMap<String, String>,
	#[serde(default)]
	body_base64: Option<String>,
}

fn default_get_method() -> String {
	"GET".to_owned()
}

async fn handle_outbound_proxy(
	State(state): State<BridgeState>,
	headers: HeaderMap,
	Json(req): Json<OutboundProxyRequest>,
) -> Response {
	if let Err(resp) = state.authorize_pool(&headers) {
		return resp;
	}

	let validated_url = match crate::outbound::validate_and_resolve_outbound_url(&req.url).await {
		Ok(u) => u,
		Err(err) => return (StatusCode::FORBIDDEN, err.to_string()).into_response(),
	};

	let method = match req.method.parse::<reqwest::Method>() {
		Ok(m) => m,
		Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
	};

	let client = reqwest::Client::builder()
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.unwrap_or_else(|_| reqwest::Client::new());

	let mut builder = client.request(method, validated_url);
	for (k, v) in req.headers {
		if !k.eq_ignore_ascii_case("host") {
			builder = builder.header(k, v);
		}
	}
	if let Some(b64) = req.body_base64 {
		match base64::engine::general_purpose::STANDARD.decode(&b64) {
			Ok(bytes) => builder = builder.body(bytes),
			Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
		}
	}

	match builder.send().await {
		Ok(resp) => {
			let status = resp.status().as_u16();
			let resp_headers: std::collections::BTreeMap<String, String> = resp
				.headers()
				.iter()
				.map(|(k, v)| {
					(
						k.as_str().to_owned(),
						String::from_utf8_lossy(v.as_bytes()).into_owned(),
					)
				})
				.collect();
			match resp.bytes().await {
				Ok(body) => Json(serde_json::json!({
					"status": status,
					"headers": resp_headers,
					"body_base64": base64::engine::general_purpose::STANDARD.encode(body),
				}))
				.into_response(),
				Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
			}
		}
		Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
	}
}

async fn handle_get_bundle(
	State(state): State<BridgeState>,
	Path(sha): Path<String>,
	headers: HeaderMap,
) -> Response {
	if let Err(resp) = state.authorize_pool(&headers) {
		return resp;
	}
	match state.bundles.get(&sha) {
		Some(bundle) => Json(bundle).into_response(),
		None => (StatusCode::NOT_FOUND, format!("bundle {sha} not found")).into_response(),
	}
}

#[derive(Deserialize)]
struct SqlRequest {
	sql: String,
	#[serde(default)]
	params: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct SqlBatchRequest {
	statements: Vec<SqlRequest>,
}

#[derive(Serialize)]
struct SqlExecuteResponse {
	columns: Vec<String>,
	rows: Vec<Vec<serde_json::Value>>,
	changes: i64,
	last_insert_row_id: Option<i64>,
}

#[derive(Serialize)]
struct SqlQueryResponse {
	columns: Vec<String>,
	rows: Vec<Vec<serde_json::Value>>,
}

fn json_to_bind_params(params: Vec<serde_json::Value>) -> Vec<BindParam> {
	params
		.into_iter()
		.map(|v| match v {
			serde_json::Value::Null => BindParam::Null,
			serde_json::Value::Bool(b) => BindParam::Integer(if b { 1 } else { 0 }),
			serde_json::Value::Number(n) => {
				if let Some(i) = n.as_i64() {
					BindParam::Integer(i)
				} else {
					BindParam::Float(n.as_f64().unwrap_or(0.0))
				}
			}
			serde_json::Value::String(s) => BindParam::Text(s),
			other => BindParam::Text(other.to_string()),
		})
		.collect()
}

fn col_to_json(v: ColumnValue) -> serde_json::Value {
	match v {
		ColumnValue::Null => serde_json::Value::Null,
		ColumnValue::Integer(i) => serde_json::Value::from(i),
		ColumnValue::Float(f) => serde_json::Value::from(f),
		ColumnValue::Text(s) => serde_json::Value::String(s),
		ColumnValue::Blob(b) => {
			serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(b))
		}
	}
}

async fn handle_sql_execute(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<SqlRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let params = if req.params.is_empty() {
		None
	} else {
		Some(json_to_bind_params(req.params))
	};
	let started = std::time::Instant::now();
	let res = ctx.sql().execute(req.sql, params).await;
	crate::metrics::global_metrics().record_bridge_sql(started.elapsed());
	match res {
		Ok(res) => Json(SqlExecuteResponse {
			columns: res.columns,
			rows: res
				.rows
				.into_iter()
				.map(|r| r.into_iter().map(col_to_json).collect())
				.collect(),
			changes: res.changes,
			last_insert_row_id: res.last_insert_row_id,
		})
		.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

async fn handle_sql_query(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<SqlRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let params = if req.params.is_empty() {
		None
	} else {
		Some(json_to_bind_params(req.params))
	};
	let started = std::time::Instant::now();
	let res = ctx.sql().query(req.sql, params).await;
	crate::metrics::global_metrics().record_bridge_sql(started.elapsed());
	match res {
		Ok(res) => Json(SqlQueryResponse {
			columns: res.columns,
			rows: res
				.rows
				.into_iter()
				.map(|r| r.into_iter().map(col_to_json).collect())
				.collect(),
		})
		.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

async fn handle_sql_batch(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<SqlBatchRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let stmts: Vec<SqliteBatchStatement> = req
		.statements
		.into_iter()
		.map(|s| SqliteBatchStatement {
			sql: s.sql,
			params: if s.params.is_empty() {
				None
			} else {
				Some(json_to_bind_params(s.params))
			},
		})
		.collect();

	let started = std::time::Instant::now();
	let res = ctx.sql().execute_batch(stmts).await;
	crate::metrics::global_metrics().record_bridge_sql(started.elapsed());
	match res {
		Ok(results) => {
			let out: Vec<SqlExecuteResponse> = results
				.into_iter()
				.map(|res| SqlExecuteResponse {
					columns: res.columns,
					rows: res
						.rows
						.into_iter()
						.map(|r| r.into_iter().map(col_to_json).collect())
						.collect(),
					changes: res.changes,
					last_insert_row_id: res.last_insert_row_id,
				})
				.collect();
			Json(out).into_response()
		}
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct KvKeyRequest {
	key: String,
}

#[derive(Deserialize)]
struct KvPutRequest {
	key: String,
	value: serde_json::Value,
}

#[derive(Deserialize)]
struct KvListRequest {
	#[serde(default)]
	prefix: String,
}

#[allow(deprecated)]
async fn handle_kv_get(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<KvKeyRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.kv().get(req.key.as_bytes()).await {
		Ok(Some(bytes)) => {
			let val: serde_json::Value = serde_json::from_slice(&bytes)
				.unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&bytes).into_owned()));
			Json(serde_json::json!({ "value": val })).into_response()
		}
		Ok(None) => Json(serde_json::json!({ "value": null })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[allow(deprecated)]
async fn handle_kv_put(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<KvPutRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let bytes = match serde_json::to_vec(&req.value) {
		Ok(b) => b,
		Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
	};
	match ctx.kv().put(req.key.as_bytes(), &bytes).await {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[allow(deprecated)]
async fn handle_kv_delete(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<KvKeyRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.kv().delete(req.key.as_bytes()).await {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[allow(deprecated)]
async fn handle_kv_list(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<KvListRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.kv().list_prefix(req.prefix.as_bytes(), Default::default()).await {
		Ok(entries) => {
			let out: Vec<serde_json::Value> = entries
				.into_iter()
				.map(|(k, v)| {
					let key = String::from_utf8_lossy(&k).into_owned();
					let val: serde_json::Value = serde_json::from_slice(&v)
						.unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&v).into_owned()));
					serde_json::json!([key, val])
				})
				.collect();
			Json(serde_json::json!({ "entries": out })).into_response()
		}
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct AlarmRequest {
	timestamp_ms: Option<i64>,
}

async fn handle_set_alarm(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<AlarmRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.set_alarm(req.timestamp_ms) {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct ScheduleAfterRequest {
	delay_ms: u64,
	action: String,
	#[serde(default)]
	args: serde_json::Value,
}

async fn handle_schedule_after(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<ScheduleAfterRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let mut cbor_args = Vec::new();
	if let Err(err) = ciborium::into_writer(&req.args, &mut cbor_args) {
		return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
	}
	match ctx
		.after(std::time::Duration::from_millis(req.delay_ms), &req.action, &cbor_args)
		.await
	{
		Ok(event_id) => Json(serde_json::json!({ "event_id": event_id })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct ScheduleAtRequest {
	timestamp_ms: i64,
	action: String,
	#[serde(default)]
	args: serde_json::Value,
}

async fn handle_schedule_at(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<ScheduleAtRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let mut cbor_args = Vec::new();
	if let Err(err) = ciborium::into_writer(&req.args, &mut cbor_args) {
		return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
	}
	match ctx.at(req.timestamp_ms, &req.action, &cbor_args).await {
		Ok(event_id) => Json(serde_json::json!({ "event_id": event_id })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct ScheduleCancelRequest {
	event_id: String,
}

async fn handle_schedule_cancel(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<ScheduleCancelRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.cancel_schedule(&req.event_id).await {
		Ok(cancelled) => Json(serde_json::json!({ "cancelled": cancelled })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct QueueSendBridgeRequest {
	name: String,
	#[serde(default)]
	body: serde_json::Value,
}

async fn handle_queue_send(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<QueueSendBridgeRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let mut cbor_body = Vec::new();
	if let Err(err) = ciborium::into_writer(&req.body, &mut cbor_body) {
		return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
	}
	match ctx.queue().send(&req.name, &cbor_body).await {
		Ok(msg) => Json(serde_json::json!({ "id": msg.id })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct QueueNextBridgeRequest {
	#[serde(default)]
	names: Option<Vec<String>>,
	#[serde(default)]
	timeout_ms: Option<u64>,
}

async fn handle_queue_next(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<QueueNextBridgeRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let opts = rivetkit_core::QueueNextOpts {
		names: req.names,
		timeout: req.timeout_ms.map(std::time::Duration::from_millis),
		signal: None,
		completable: false,
	};
	match ctx.queue().next(opts).await {
		Ok(Some(msg)) => {
			let body: serde_json::Value = ciborium::from_reader(std::io::Cursor::new(&msg.body))
				.or_else(|_| serde_json::from_slice(&msg.body))
				.unwrap_or(serde_json::Value::Null);
			Json(serde_json::json!({
				"message": {
					"id": msg.id,
					"name": msg.name,
					"body": body,
				}
			}))
			.into_response()
		}
		Ok(None) => Json(serde_json::json!({ "message": null })).into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

async fn handle_sleep(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.sleep() {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

async fn handle_destroy(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	match ctx.destroy() {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct EventSendRequest {
	event: String,
	#[serde(default)]
	args: serde_json::Value,
}

async fn handle_broadcast(
	State(state): State<BridgeState>,
	Path(actor_id): Path<String>,
	headers: HeaderMap,
	Json(req): Json<EventSendRequest>,
) -> Response {
	let ctx = match state.authorize_actor(&actor_id, &headers) {
		Ok(ctx) => ctx,
		Err(resp) => return resp,
	};
	let mut bytes = Vec::new();
	if let Err(err) = ciborium::into_writer(&req.args, &mut bytes) {
		return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
	}
	ctx.broadcast(&req.event, &bytes);
	StatusCode::NO_CONTENT.into_response()
}

async fn handle_conn_send(
	State(state): State<BridgeState>,
	Path((actor_id, conn_id)): Path<(String, String)>,
	headers: HeaderMap,
	Json(req): Json<EventSendRequest>,
) -> Response {
	let entry = match state.authorize_actor_entry(&actor_id, &headers) {
		Ok(e) => e,
		Err(resp) => return resp,
	};
	let Some(conn) = entry.connections.read_sync(&conn_id, |_, c| c.clone()) else {
		return (StatusCode::NOT_FOUND, "connection not found").into_response();
	};
	let mut bytes = Vec::new();
	if let Err(err) = ciborium::into_writer(&req.args, &mut bytes) {
		return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
	}
	conn.send(&req.event, &bytes);
	StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct DisconnectRequest {
	#[serde(default)]
	reason: Option<String>,
}

async fn handle_conn_disconnect(
	State(state): State<BridgeState>,
	Path((actor_id, conn_id)): Path<(String, String)>,
	headers: HeaderMap,
	Json(req): Json<DisconnectRequest>,
) -> Response {
	let entry = match state.authorize_actor_entry(&actor_id, &headers) {
		Ok(e) => e,
		Err(resp) => return resp,
	};
	let Some(conn) = entry.connections.read_sync(&conn_id, |_, c| c.clone()) else {
		return (StatusCode::NOT_FOUND, "connection not found").into_response();
	};
	match conn.disconnect(req.reason.as_deref()).await {
		Ok(()) => StatusCode::NO_CONTENT.into_response(),
		Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
	}
}

#[derive(Deserialize)]
struct WsSendRequest {
	kind: String,
	data: String,
}

async fn handle_ws_send(
	State(state): State<BridgeState>,
	Path((actor_id, conn_id)): Path<(String, String)>,
	headers: HeaderMap,
	Json(req): Json<WsSendRequest>,
) -> Response {
	let entry = match state.authorize_actor_entry(&actor_id, &headers) {
		Ok(e) => e,
		Err(resp) => return resp,
	};
	let Some(ws) = entry.websockets.read_sync(&conn_id, |_, w| w.clone()) else {
		return (StatusCode::NOT_FOUND, "websocket not found").into_response();
	};
	let msg = match req.kind.as_str() {
		"binary" => match base64::engine::general_purpose::STANDARD.decode(&req.data) {
			Ok(bytes) => WsMessage::Binary(bytes),
			Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
		},
		_ => WsMessage::Text(req.data),
	};
	ws.send(msg);
	StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct WsCloseRequest {
	#[serde(default)]
	code: Option<u16>,
	#[serde(default)]
	reason: Option<String>,
}

async fn handle_ws_close(
	State(state): State<BridgeState>,
	Path((actor_id, conn_id)): Path<(String, String)>,
	headers: HeaderMap,
	Json(req): Json<WsCloseRequest>,
) -> Response {
	let entry = match state.authorize_actor_entry(&actor_id, &headers) {
		Ok(e) => e,
		Err(resp) => return resp,
	};
	let Some(ws) = entry.websockets.read_sync(&conn_id, |_, w| w.clone()) else {
		return (StatusCode::NOT_FOUND, "websocket not found").into_response();
	};
	ws.close(req.code, req.reason).await;
	StatusCode::NO_CONTENT.into_response()
}

#[cfg(test)]
mod tests {
	use super::*;
	use axum::body::Body;
	use axum::http::Request;
	use std::collections::BTreeMap;
	use tower::ServiceExt;

	use crate::bundle::{BundleModule, ModuleKind, ReleaseBundle};

	#[tokio::test]
	async fn bundle_endpoint_enforces_pool_capability_token() {
		let store = Arc::new(BundleStore::new());
		let mut modules = BTreeMap::new();
		modules.insert(
			"index.mjs".to_owned(),
			BundleModule {
				kind: ModuleKind::Js,
				content: "export default {};".to_owned(),
			},
		);
		let sha = store
			.put(ReleaseBundle {
				main_module: "index.mjs".to_owned(),
				compatibility_date: "2026-12-11".to_owned(),
				compatibility_flags: vec!["nodejs_compat".to_owned()],
				actors: vec!["counter".to_owned()],
				env: BTreeMap::new(),
				modules,
			})
			.unwrap();

		let bridge = BridgeState::new(store);
		bridge.register_pool_token("ns1", "pool1", "secret-token".to_owned());
		let app = bridge_router(bridge);

		// Missing token -> 401
		let res = app
			.clone()
			.oneshot(
				Request::builder()
					.uri(format!("/bridge/bundles/{sha}"))
					.body(Body::empty())
					.unwrap(),
			)
			.await
			.unwrap();
		assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

		// Wrong token -> 403
		let res = app
			.clone()
			.oneshot(
				Request::builder()
					.uri(format!("/bridge/bundles/{sha}"))
					.header(HEADER_NAMESPACE, "ns1")
					.header(HEADER_POOL, "pool1")
					.header(HEADER_POOL_TOKEN, "wrong-token!")
					.body(Body::empty())
					.unwrap(),
			)
			.await
			.unwrap();
		assert_eq!(res.status(), StatusCode::FORBIDDEN);

		// Valid token -> 200
		let res = app
			.oneshot(
				Request::builder()
					.uri(format!("/bridge/bundles/{sha}"))
					.header(HEADER_NAMESPACE, "ns1")
					.header(HEADER_POOL, "pool1")
					.header(HEADER_POOL_TOKEN, "secret-token")
					.body(Body::empty())
					.unwrap(),
			)
			.await
			.unwrap();
		assert_eq!(res.status(), StatusCode::OK);
	}
}
