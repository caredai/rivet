use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use rivetkit_core::{
	ActorConfig, ActorEvent, ActorFactory, ActorHttpResponse, ActorStart, Response, StateDelta,
	actor::task_types::ShutdownKind,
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
		let url = format!("{}{}", self.workerd_base_url, path);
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

async fn run_actor_loop(
	mut start: ActorStart,
	bridge: BridgeState,
	target: WorkerdDispatchTarget,
) -> Result<()> {
	let actor_id = start.ctx.actor_id().to_owned();
	let actor_name = start.ctx.name().to_owned();
	let capability_token = generate_capability_token();

	bridge.register_actor(
		actor_id.clone(),
		ActorBridgeEntry {
			ctx: start.ctx.clone(),
			capability_token: capability_token.clone(),
			namespace: target.namespace.clone(),
			pool: target.pool.clone(),
		},
	);
	let _guard = ActorBridgeGuard {
		bridge: bridge.clone(),
		actor_id: actor_id.clone(),
	};

	let snapshot_json = start
		.snapshot
		.as_deref()
		.and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok());
	let input_json = start
		.input
		.as_deref()
		.and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok());

	let start_payload = serde_json::json!({
		"actor_id": actor_id,
		"actor_name": actor_name,
		"key": start.ctx.key().iter().map(|seg| format!("{seg:?}")).collect::<Vec<_>>(),
		"is_new": start.is_new,
		"snapshot": snapshot_json,
		"input": input_json,
		"capability_token": capability_token,
	});

	target
		.post_json("/internal/actor/start", &start_payload)
		.await
		.with_context(|| format!("start actor `{actor_id}` in workerd isolate"))?;

	while let Some(event) = start.events.recv().await {
		match event {
			ActorEvent::Action {
				name,
				args,
				reply,
				..
			} => {
				let args_json = serde_json::from_slice::<Value>(&args).unwrap_or(Value::Array(vec![]));
				let payload = serde_json::json!({
					"actor_id": actor_id,
					"name": name,
					"args": args_json,
				});
				let outcome = target
					.post_json("/internal/actor/action", &payload)
					.await
					.and_then(|v| {
						serde_json::to_vec(&v.get("result").cloned().unwrap_or(Value::Null))
							.context("encode action result")
					});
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
						let bytes = serde_json::to_vec(&v.get("state").cloned().unwrap_or(Value::Null))
							.context("encode serialized state")?;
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
				break;
			}
			ActorEvent::ConnectionPreflight { reply, .. }
			| ActorEvent::ConnectionOpen { reply, .. }
			| ActorEvent::SubscribeRequest { reply, .. }
			| ActorEvent::DisconnectConn { reply, .. }
			| ActorEvent::RunWake { reply, .. } => {
				reply.send(Ok(()));
			}
			ActorEvent::ConnectionClosed { .. } => {}
			ActorEvent::WebSocketOpen { reply, .. } => {
				reply.send(Ok(()));
			}
			ActorEvent::QueueSend { reply, .. } => {
				reply.send(Ok(rivetkit_core::QueueSendResult {
					status: rivetkit_core::QueueSendStatus::Completed,
					response: None,
				}));
			}
			ActorEvent::WorkflowHistoryRequested { reply }
			| ActorEvent::WorkflowReplayRequested { reply, .. } => {
				reply.send(Ok(None));
			}
		}
	}

	Ok(())
}
