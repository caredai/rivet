use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use rivetkit_core::{
	ActorConfig, ActorEvent, ActorFactory, ActorHttpResponse, ActorStart, RequestSaveOpts, Response,
	StateDelta, WsMessage, actor::task_types::ShutdownKind,
};
use serde_json::Value;

use crate::bridge::{
	ActorBridgeEntry, BridgeState, HEADER_NAMESPACE, HEADER_POOL, HEADER_POOL_TOKEN,
	generate_capability_token,
};

const HEADER_CACHE_KEY: &str = "x-rivet-cache-key";
const HEADER_BUNDLE_SHA: &str = "x-rivet-bundle-sha";
const HEADER_ACTOR_ID: &str = "x-rivet-actor-id";

#[derive(Clone)]
pub struct WorkerdDispatchTarget {
	pub workerd_base_url: String,
	pub namespace: String,
	pub pool: String,
	pub bundle_sha: String,
	pub pool_token: String,
	pub client: reqwest::Client,
}

impl WorkerdDispatchTarget {
	fn cache_key(&self) -> String {
		format!("{}:{}:{}", self.namespace, self.pool, self.bundle_sha)
	}

	async fn post_json(&self, path: &str, payload: &Value) -> Result<Value> {
		let started = std::time::Instant::now();
		let url = format!("{}{}", self.workerd_base_url, path);
		let res: Result<Value> = async {
			let resp = self
				.client
				.post(&url)
				.header(HEADER_CACHE_KEY, self.cache_key())
				.header(HEADER_BUNDLE_SHA, &self.bundle_sha)
				.header(HEADER_POOL_TOKEN, &self.pool_token)
				.header(HEADER_NAMESPACE, &self.namespace)
				.header(HEADER_POOL, &self.pool)
				.json(payload)
				.send()
				.await
				.with_context(|| format!("dispatch POST {path} to workerd"))?;

			let status = resp.status();
			if !status.is_success() {
				let body = resp.text().await.unwrap_or_default();
				bail!("workerd {path} failed with HTTP {status}: {body}");
			}
			resp.json::<Value>()
				.await
				.with_context(|| format!("decode JSON response from workerd {path}"))
		}
		.await;
		crate::metrics::global_metrics().record_isolate_request(started.elapsed(), res.is_ok());
		res
	}
}

struct ActorBridgeGuard {
	bridge: BridgeState,
	actor_id: String,
}

impl Drop for ActorBridgeGuard {
	fn drop(&mut self) {
		self.bridge.remove_actor(&self.actor_id);
	}
}

/// Builds a `rivetkit_core::ActorFactory` that executes the actor inside a
/// `workerd` Dynamic Worker Isolate while keeping SQLite/Depot & Envoy on the Rust host.
pub fn build_workerd_actor_factory(
	config: ActorConfig,
	bridge: BridgeState,
	target: WorkerdDispatchTarget,
) -> ActorFactory {
	ActorFactory::new(config, move |start: ActorStart| {
		let bridge = bridge.clone();
		let target = target.clone();
		Box::pin(async move { run_actor_loop(start, bridge, target).await })
	})
}

fn cbor_decode_json(bytes: &[u8]) -> Value {
	if bytes.is_empty() {
		return Value::Null;
	}
	ciborium::from_reader::<Value, _>(std::io::Cursor::new(bytes))
		.or_else(|_| serde_json::from_slice::<Value>(bytes))
		.unwrap_or(Value::Null)
}

fn cbor_encode_json(value: &Value) -> Result<Vec<u8>> {
	let mut buf = Vec::new();
	ciborium::into_writer(value, &mut buf).context("encode value as CBOR")?;
	Ok(buf)
}

async fn run_actor_loop(
	mut start: ActorStart,
	bridge: BridgeState,
	target: WorkerdDispatchTarget,
) -> Result<()> {
	let actor_id = start.ctx.actor_id().to_owned();
	let actor_name = start.ctx.name().to_owned();
	let capability_token = generate_capability_token();

	let entry = ActorBridgeEntry::new(
		start.ctx.clone(),
		capability_token.clone(),
		target.namespace.clone(),
		target.pool.clone(),
	);
	bridge.register_actor(actor_id.clone(), entry.clone());
	let _guard = ActorBridgeGuard {
		bridge: bridge.clone(),
		actor_id: actor_id.clone(),
	};

	let snapshot_json = start
		.snapshot
		.as_deref()
		.filter(|b| !b.is_empty())
		.map(cbor_decode_json);
	let input_json = start
		.input
		.as_deref()
		.filter(|b| !b.is_empty())
		.map(cbor_decode_json);

	let mut hibernated_json = Vec::with_capacity(start.hibernated.len());
	for (conn, conn_state_bytes) in &start.hibernated {
		let conn_id = conn.id().to_owned();
		let _ = entry.connections.remove_sync(&conn_id);
		let _ = entry.connections.insert_sync(conn_id.clone(), conn.clone());
		hibernated_json.push(serde_json::json!({
			"conn_id": conn_id,
			"params": cbor_decode_json(&conn.params()),
			"state": if conn_state_bytes.is_empty() { Value::Null } else { cbor_decode_json(conn_state_bytes) },
		}));
	}

	let start_payload = serde_json::json!({
		"actor_id": actor_id,
		"actor_name": actor_name,
		"key": start.ctx.key().iter().map(|seg| format!("{seg:?}")).collect::<Vec<_>>(),
		"is_new": start.is_new,
		"snapshot": snapshot_json,
		"input": input_json,
		"hibernated": hibernated_json,
		"capability_token": capability_token,
	});

	target
		.post_json("/internal/actor/start", &start_payload)
		.await
		.with_context(|| format!("start actor `{actor_id}` in workerd isolate"))?;
	start.ctx.request_save(RequestSaveOpts::default());

	while let Some(event) = start.events.recv().await {
		match event {
			ActorEvent::Action {
				name,
				args,
				conn,
				reply,
				..
			} => {
				let args_json = if args.is_empty() {
					Value::Array(vec![])
				} else {
					cbor_decode_json(&args)
				};
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"name": name,
					"args": args_json,
					"conn_id": conn.as_ref().map(|c| c.id()),
				});
				let outcome = target
					.post_json("/internal/actor/action", &payload)
					.await
					.and_then(|v| cbor_encode_json(&v.get("result").cloned().unwrap_or(Value::Null)));
				if outcome.is_ok() {
					start.ctx.request_save(RequestSaveOpts::default());
				}
				reply.send(outcome);
			}
			ActorEvent::HttpRequest { request, reply, .. } => {
				let (method, uri, headers, body) = request.to_parts();
				let url = format!("{}/internal/actor/http", target.workerd_base_url);
				let mut req_builder = target
					.client
					.request(
						method.parse().unwrap_or(reqwest::Method::GET),
						&url,
					)
					.header(HEADER_CACHE_KEY, target.cache_key())
					.header(HEADER_BUNDLE_SHA, &target.bundle_sha)
					.header(HEADER_POOL_TOKEN, &target.pool_token)
					.header(HEADER_NAMESPACE, &target.namespace)
					.header(HEADER_POOL, &target.pool)
					.header(HEADER_ACTOR_ID, &actor_id)
					.header("x-rivet-original-uri", uri)
					.body(body);

				for (k, v) in headers {
					if !k.eq_ignore_ascii_case("host") {
						req_builder = req_builder.header(k, v);
					}
				}

				let outcome = async {
					let resp = req_builder.send().await?;
					let status = resp.status().as_u16();
					let resp_headers: HashMap<String, String> = resp
						.headers()
						.iter()
						.map(|(k, v)| {
							(
								k.as_str().to_owned(),
								String::from_utf8_lossy(v.as_bytes()).into_owned(),
							)
						})
						.collect();
					let resp_body = resp.bytes().await?.to_vec();
					let core_resp = Response::from_parts(status, resp_headers, resp_body)?;
					Ok::<ActorHttpResponse, anyhow::Error>(ActorHttpResponse::Buffered(core_resp))
				}
				.await;
				reply.send(outcome);
			}
			ActorEvent::SerializeState { reply, .. } => {
				let payload = serde_json::json!({ "actor_id": actor_id });
				let outcome = target
					.post_json("/internal/actor/serialize-state", &payload)
					.await
					.and_then(|v| {
						let bytes = cbor_encode_json(&v.get("state").cloned().unwrap_or(Value::Null))?;
						Ok(vec![StateDelta::ActorState(bytes)])
					});
				reply.send(outcome);
			}
			ActorEvent::RunGracefulCleanup { reason, reply } => {
				let reason_str = match reason {
					ShutdownKind::Sleep => "sleep",
					ShutdownKind::Destroy => "destroy",
				};
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"reason": reason_str,
				});
				let outcome = target
					.post_json("/internal/actor/cleanup", &payload)
					.await
					.map(|_| ());
				reply.send(outcome);
			}
			ActorEvent::ConnectionPreflight {
				conn,
				params,
				reply,
				..
			} => {
				let params_json = cbor_decode_json(&params);
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"conn_id": conn.id(),
					"params": params_json,
				});
				let outcome = target
					.post_json("/internal/actor/conn-preflight", &payload)
					.await
					.map(|_| ());
				reply.send(outcome);
			}
			ActorEvent::ConnectionOpen { conn, reply, .. } => {
				let conn_id = conn.id().to_owned();
				let params_json = cbor_decode_json(&conn.params());
				let _ = entry.connections.remove_sync(&conn_id);
				let _ = entry.connections.insert_sync(conn_id.clone(), conn.clone());
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"conn_id": conn_id,
					"params": params_json,
					"hibernatable": conn.is_hibernatable(),
				});
				let outcome = target
					.post_json("/internal/actor/conn-open", &payload)
					.await
					.map(|_| ());
				reply.send(outcome);
			}
			ActorEvent::ConnectionClosed { conn } => {
				let conn_id = conn.id().to_owned();
				let _ = entry.connections.remove_sync(&conn_id);
				let _ = entry.websockets.remove_sync(&conn_id);
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"conn_id": conn_id,
				});
				let _ = target.post_json("/internal/actor/conn-close", &payload).await;
			}
			ActorEvent::WebSocketOpen {
				conn, ws, reply, ..
			} => {
				let conn_id = conn.id().to_owned();
				let _ = entry.connections.remove_sync(&conn_id);
				let _ = entry.connections.insert_sync(conn_id.clone(), conn.clone());
				let _ = entry.websockets.remove_sync(&conn_id);
				let _ = entry.websockets.insert_sync(conn_id.clone(), ws.clone());

				// Forward incoming client WebSocket frames to the Isolate
				let msg_target = target.clone();
				let msg_actor_id = actor_id.clone();
				let msg_conn_id = conn_id.clone();
				ws.configure_message_event_callback(Some(Arc::new(move |msg, _idx| {
					let (kind, data) = match msg {
						WsMessage::Text(text) => ("text", text),
						WsMessage::Binary(bytes) => (
							"binary",
							base64::engine::general_purpose::STANDARD.encode(bytes),
						),
					};
					let t = msg_target.clone();
					let payload = serde_json::json!({
						"actor_id": msg_actor_id,
						"conn_id": msg_conn_id,
						"kind": kind,
						"data": data,
					});
					tokio::spawn(async move {
						if let Err(err) = t.post_json("/internal/actor/ws-message", &payload).await {
							tracing::warn!(?err, "failed to forward ws message to isolate");
						}
					});
					Ok(())
				})));

				// Forward WebSocket close events to the Isolate
				let close_target = target.clone();
				let close_actor_id = actor_id.clone();
				let close_conn_id = conn_id.clone();
				let close_ws_map = entry.websockets.clone();
				ws.configure_close_event_callback(Some(Arc::new(
					move |code, reason, was_clean| {
						let t = close_target.clone();
						let a_id = close_actor_id.clone();
						let c_id = close_conn_id.clone();
						let ws_map = close_ws_map.clone();
						Box::pin(async move {
							let _ = ws_map.remove_sync(&c_id);
							let payload = serde_json::json!({
								"actor_id": a_id,
								"conn_id": c_id,
								"code": code,
								"reason": reason,
								"was_clean": was_clean,
							});
							let _ = t.post_json("/internal/actor/ws-close", &payload).await;
							Ok(())
						})
					},
				)));

				let payload = serde_json::json!({
					"actor_id": actor_id,
					"conn_id": conn_id,
				});
				let outcome = target
					.post_json("/internal/actor/ws-open", &payload)
					.await
					.map(|_| ());
				reply.send(outcome);
			}
			ActorEvent::SubscribeRequest { reply, .. }
			| ActorEvent::DisconnectConn { reply, .. } => {
				reply.send(Ok(()));
			}
			ActorEvent::RunWake {
				wake_at,
				wake_revision,
				reply,
			} => {
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"wake_at": wake_at,
					"wake_revision": wake_revision,
				});
				let outcome = target
					.post_json("/internal/actor/run-wake", &payload)
					.await
					.map(|_| ());
				reply.send(outcome);
			}
			ActorEvent::QueueSend {
				name,
				body,
				conn,
				reply,
				..
			} => {
				let body_json = cbor_decode_json(&body);
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"name": name,
					"body": body_json,
					"conn_id": conn.id(),
				});
				let outcome = match target.post_json("/internal/actor/queue-send", &payload).await {
					Ok(v) => {
						let handled = v.get("handled").and_then(|b| b.as_bool()).unwrap_or(false);
						if handled {
							let response = v
								.get("response")
								.filter(|r| !r.is_null())
								.map(cbor_encode_json)
								.transpose();
							response.map(|resp| rivetkit_core::QueueSendResult {
								status: rivetkit_core::QueueSendStatus::Completed,
								response: resp,
							})
						} else {
							start
								.ctx
								.queue()
								.send(&name, &body)
								.await
								.map(|_| rivetkit_core::QueueSendResult {
									status: rivetkit_core::QueueSendStatus::Completed,
									response: None,
								})
						}
					}
					Err(err) => Err(err),
				};
				reply.send(outcome);
			}
			ActorEvent::WorkflowHistoryRequested { reply }
			| ActorEvent::WorkflowReplayRequested { reply, .. } => {
				reply.send(Ok(None));
			}
		}
	}

	let _ = target
		.post_json("/internal/actor/evict", &serde_json::json!({ "actor_id": actor_id }))
		.await;

	Ok(())
}
