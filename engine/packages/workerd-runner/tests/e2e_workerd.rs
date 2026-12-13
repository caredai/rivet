use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use rivet_workerd_runner::bridge::{
	BridgeState, HEADER_NAMESPACE, HEADER_POOL, HEADER_POOL_TOKEN, bridge_router,
};
use rivet_workerd_runner::bundle::{BundleModule, BundleStore, ModuleKind, ReleaseBundle};
use rivet_workerd_runner::supervisor::{WorkerdShardPool, WorkerdSupervisor};
use serde_json::Value;
use tokio::net::TcpListener;

fn sample_counter_bundle() -> ReleaseBundle {
	let mut modules = BTreeMap::new();
	modules.insert(
		"index.mjs".to_owned(),
		BundleModule {
			kind: ModuleKind::Js,
			content: r#"
export const actors = {
  counter: {
    state: { count: 0 },
    actions: {
      increment(c, amount = 1) {
        c.state.count += amount;
        return c.state.count;
      },
      getCount(c) {
        return c.state.count;
      },
    },
    onRequest(c, request) {
      return new Response(`count=${c.state.count} actor=${c.actorId}`);
    },
  },
};
"#
			.to_owned(),
		},
	);

	ReleaseBundle {
		main_module: "index.mjs".to_owned(),
		compatibility_date: "2026-12-11".to_owned(),
		compatibility_flags: vec!["nodejs_compat".to_owned()],
		actors: vec!["counter".to_owned()],
		env: BTreeMap::new(),
		modules,
	}
}

#[tokio::test]
async fn fetch_bundle_from_http_s3_url_and_verify_sha256() {
	let bundle = sample_counter_bundle();
	let expected_sha = bundle.compute_sha256().unwrap();
	let bundle_json = serde_json::to_string(&bundle).unwrap();

	let app = Router::new().route(
		"/releases/counter.json",
		get(move || {
			let body = bundle_json.clone();
			async move { ([("content-type", "application/json")], body) }
		}),
	);

	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		let _ = axum::serve(listener, app).await;
	});

	let store = BundleStore::new();
	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let url = format!("http://{addr}/releases/counter.json");

	// Mismatched SHA-256 must fail
	assert!(
		store
			.fetch_from_url(&client, &url, Some("00000000"))
			.await
			.is_err()
	);

	// Matching SHA-256 succeeds and caches
	let (sha, loaded) = store
		.fetch_from_url(&client, &url, Some(&expected_sha))
		.await
		.unwrap();
	assert_eq!(sha, expected_sha);
	assert_eq!(loaded.actors, vec!["counter".to_owned()]);

	server.abort();
}

#[tokio::test]
async fn outbound_proxy_blocks_ssrf_metadata_endpoint() {
	let store = Arc::new(BundleStore::new());
	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-sec", "pool-sec", "tok-123".to_owned());

	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let app = bridge_router(bridge);
	let server = tokio::spawn(async move {
		let _ = axum::serve(listener, app).await;
	});

	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let resp = client
		.post(format!("http://{addr}/bridge/outbound"))
		.header(HEADER_NAMESPACE, "ns-sec")
		.header(HEADER_POOL, "pool-sec")
		.header(HEADER_POOL_TOKEN, "tok-123")
		.json(&serde_json::json!({
			"url": "http://169.254.169.254/latest/meta-data/",
			"method": "GET"
		}))
		.send()
		.await
		.unwrap();

	assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
	server.abort();
}

fn find_workerd_binary() -> Option<PathBuf> {
	if let Ok(path) = std::env::var("RIVET_WORKERD_BIN") {
		let p = PathBuf::from(path);
		if p.is_file() {
			return Some(p);
		}
	}
	let local_bazel = PathBuf::from("/Users/ridewindx/Code/frameworks/workerd/bazel-bin/src/workerd/server/workerd");
	if local_bazel.is_file() {
		return Some(local_bazel);
	}
	None
}

#[tokio::test]
async fn e2e_real_workerd_dynamic_isolate_counter_lifecycle() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_dynamic_isolate_counter_lifecycle: workerd binary not built yet");
		return;
	};

	// 1. Start local HOST_BRIDGE server
	let store = Arc::new(BundleStore::new());
	let bundle = sample_counter_bundle();
	let sha = store.put(bundle).unwrap();

	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-e2e", "pool-e2e", "pool-secret".to_owned());

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge)).await;
	});

	// 2. Pick a free local port for workerd IPC and spawn real workerd
	let ipc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ipc_addr = ipc_probe.local_addr().unwrap();
	drop(ipc_probe);

	let supervisor = WorkerdSupervisor::spawn(&workerd_bin, ipc_addr, bridge_addr)
		.expect("spawn real workerd process");

	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{ipc_addr}");

	// Wait for Dispatcher /health
	let mut ready = false;
	for _ in 0..50 {
		if let Ok(r) = client.get(format!("{base}/health")).send().await {
			if r.status().is_success() {
				ready = true;
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert!(ready, "workerd dispatcher did not become ready on {base}");

	let cache_key = format!("ns-e2e:pool-e2e:{sha}");
	let dispatch = |path: &str, body: Value| {
		let client = client.clone();
		let url = format!("{base}{path}");
		let cache_key = cache_key.clone();
		let sha = sha.clone();
		async move {
			client
				.post(url)
				.header("x-rivet-cache-key", cache_key)
				.header("x-rivet-bundle-sha", sha)
				.header(HEADER_POOL_TOKEN, "pool-secret")
				.header(HEADER_NAMESPACE, "ns-e2e")
				.header(HEADER_POOL, "pool-e2e")
				.json(&body)
				.send()
				.await
				.unwrap()
		}
	};

	// 3. Start actor inside dynamic V8 Isolate
	let start_res = dispatch(
		"/internal/actor/start",
		serde_json::json!({
			"actor_id": "actor-1",
			"actor_name": "counter",
			"key": ["room-1"],
			"is_new": true,
			"capability_token": "cap-1"
		}),
	)
	.await;
	assert!(
		start_res.status().is_success(),
		"start failed: {}",
		start_res.text().await.unwrap_or_default()
	);

	// 4. Invoke actions inside the Isolate
	let inc1: Value = dispatch(
		"/internal/actor/action",
		serde_json::json!({
			"actor_id": "actor-1",
			"name": "increment",
			"args": [5]
		}),
	)
	.await
	.json()
	.await
	.unwrap();
	assert_eq!(inc1["result"], 5);

	let inc2: Value = dispatch(
		"/internal/actor/action",
		serde_json::json!({
			"actor_id": "actor-1",
			"name": "increment",
			"args": [3]
		}),
	)
	.await
	.json()
	.await
	.unwrap();
	assert_eq!(inc2["result"], 8);

	// 5. Serialize state snapshot
	let snap: Value = dispatch(
		"/internal/actor/serialize-state",
		serde_json::json!({ "actor_id": "actor-1" }),
	)
	.await
	.json()
	.await
	.unwrap();
	assert_eq!(snap["state"]["count"], 8);

	// 6. Cleanup (sleep)
	let cleanup_res = dispatch(
		"/internal/actor/cleanup",
		serde_json::json!({ "actor_id": "actor-1", "reason": "sleep" }),
	)
	.await;
	assert!(cleanup_res.status().is_success());

	supervisor.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_real_workerd_multi_pool_isolation() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_multi_pool_isolation: workerd binary not built yet");
		return;
	};

	let make_bundle = |tag: &str| {
		let mut modules = BTreeMap::new();
		modules.insert(
			"index.mjs".to_owned(),
			BundleModule {
				kind: ModuleKind::Js,
				content: format!(
					r#"
let localHits = 0;
export const actors = {{
  greeter: {{
    state: {{ tag: "{tag}" }},
    actions: {{
      greet(c) {{
        localHits += 1;
        return `${{c.state.tag}}:${{localHits}}`;
      }},
    }},
  }},
}};
"#
				),
			},
		);
		ReleaseBundle {
			main_module: "index.mjs".to_owned(),
			compatibility_date: "2026-12-11".to_owned(),
			compatibility_flags: vec![],
			actors: vec!["greeter".to_owned()],
			env: BTreeMap::new(),
			modules,
		}
	};

	let store = Arc::new(BundleStore::new());
	let sha_a = store.put(make_bundle("pool-a")).unwrap();
	let sha_b = store.put(make_bundle("pool-b")).unwrap();

	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-a", "pool-a", "token-a".to_owned());
	bridge.register_pool_token("ns-b", "pool-b", "token-b".to_owned());

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge)).await;
	});

	let ipc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ipc_addr = ipc_probe.local_addr().unwrap();
	drop(ipc_probe);

	let supervisor = WorkerdSupervisor::spawn(&workerd_bin, ipc_addr, bridge_addr)
		.expect("spawn real workerd process");

	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{ipc_addr}");

	for _ in 0..50 {
		if let Ok(r) = client.get(format!("{base}/health")).send().await {
			if r.status().is_success() {
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}

	// Start greeter in pool-a and pool-b inside the same workerd process
	for (ns, pool, sha, tok, actor_id) in [
		("ns-a", "pool-a", &sha_a, "token-a", "a-1"),
		("ns-b", "pool-b", &sha_b, "token-b", "b-1"),
	] {
		let resp = client
			.post(format!("{base}/internal/actor/start"))
			.header("x-rivet-cache-key", format!("{ns}:{pool}:{sha}"))
			.header("x-rivet-bundle-sha", sha)
			.header(HEADER_POOL_TOKEN, tok)
			.header(HEADER_NAMESPACE, ns)
			.header(HEADER_POOL, pool)
			.json(&serde_json::json!({
				"actor_id": actor_id,
				"actor_name": "greeter",
				"is_new": true,
				"capability_token": format!("cap-{actor_id}")
			}))
			.send()
			.await
			.unwrap();
		assert!(resp.status().is_success());
	}

	// Verify module-level globals (`localHits`) are strictly isolated between V8 Isolates
	let res_a: Value = client
		.post(format!("{base}/internal/actor/action"))
		.header("x-rivet-cache-key", format!("ns-a:pool-a:{sha_a}"))
		.header("x-rivet-bundle-sha", &sha_a)
		.header(HEADER_POOL_TOKEN, "token-a")
		.header(HEADER_NAMESPACE, "ns-a")
		.header(HEADER_POOL, "pool-a")
		.json(&serde_json::json!({ "actor_id": "a-1", "name": "greet", "args": [] }))
		.send()
		.await
		.unwrap()
		.json()
		.await
		.unwrap();
	assert_eq!(res_a["result"], "pool-a:1");

	let res_b: Value = client
		.post(format!("{base}/internal/actor/action"))
		.header("x-rivet-cache-key", format!("ns-b:pool-b:{sha_b}"))
		.header("x-rivet-bundle-sha", &sha_b)
		.header(HEADER_POOL_TOKEN, "token-b")
		.header(HEADER_NAMESPACE, "ns-b")
		.header(HEADER_POOL, "pool-b")
		.json(&serde_json::json!({ "actor_id": "b-1", "name": "greet", "args": [] }))
		.send()
		.await
		.unwrap()
		.json()
		.await
		.unwrap();
	assert_eq!(res_b["result"], "pool-b:1");

	// Cross-pool token spoofing must be rejected by HOST_BRIDGE
	let spoof = client
		.get(format!("http://{bridge_addr}/bridge/bundles/{sha_b}"))
		.header(HEADER_NAMESPACE, "ns-b")
		.header(HEADER_POOL, "pool-b")
		.header(HEADER_POOL_TOKEN, "token-a")
		.send()
		.await
		.unwrap();
	assert_eq!(spoof.status(), reqwest::StatusCode::FORBIDDEN);

	supervisor.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_real_workerd_isolate_global_outbound_blocks_ssrf() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_isolate_global_outbound_blocks_ssrf: workerd binary not built yet");
		return;
	};

	let mut modules = BTreeMap::new();
	modules.insert(
		"index.mjs".to_owned(),
		BundleModule {
			kind: ModuleKind::Js,
			content: r#"
export const actors = {
  fetcher: {
    state: {},
    actions: {
      async tryMetadata() {
        const resp = await fetch("http://169.254.169.254/latest/meta-data/");
        return { status: resp.status, body: await resp.text() };
      },
    },
  },
};
"#
			.to_owned(),
		},
	);
	let bundle = ReleaseBundle {
		main_module: "index.mjs".to_owned(),
		compatibility_date: "2026-12-11".to_owned(),
		compatibility_flags: vec![],
		actors: vec!["fetcher".to_owned()],
		env: BTreeMap::new(),
		modules,
	};

	let store = Arc::new(BundleStore::new());
	let sha = store.put(bundle).unwrap();
	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-ssrf", "pool-ssrf", "tok-ssrf".to_owned());

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge)).await;
	});

	let shard_pool = WorkerdShardPool::spawn(&workerd_bin, "127.0.0.1:0".parse().unwrap(), 2, bridge_addr)
		.await
		.expect("spawn 2-shard workerd pool");
	let urls = shard_pool.base_urls();
	assert_eq!(urls.len(), 2);

	let client = reqwest::Client::builder().no_proxy().build().unwrap();

	// Verify both shards become healthy
	for base in &urls {
		let mut ok = false;
		for _ in 0..50 {
			if let Ok(r) = client.get(format!("{base}/health")).send().await {
				if r.status().is_success() {
					ok = true;
					break;
				}
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		assert!(ok, "workerd shard {base} did not become ready");
	}

	let base = &urls[0];
	let cache_key = format!("ns-ssrf:pool-ssrf:{sha}");

	let start = client
		.post(format!("{base}/internal/actor/start"))
		.header("x-rivet-cache-key", &cache_key)
		.header("x-rivet-bundle-sha", &sha)
		.header(HEADER_POOL_TOKEN, "tok-ssrf")
		.header(HEADER_NAMESPACE, "ns-ssrf")
		.header(HEADER_POOL, "pool-ssrf")
		.json(&serde_json::json!({
			"actor_id": "ssrf-1",
			"actor_name": "fetcher",
			"is_new": true,
			"capability_token": "cap-ssrf-1"
		}))
		.send()
		.await
		.unwrap();
	assert!(start.status().is_success());

	let res: Value = client
		.post(format!("{base}/internal/actor/action"))
		.header("x-rivet-cache-key", &cache_key)
		.header("x-rivet-bundle-sha", &sha)
		.header(HEADER_POOL_TOKEN, "tok-ssrf")
		.header(HEADER_NAMESPACE, "ns-ssrf")
		.header(HEADER_POOL, "pool-ssrf")
		.json(&serde_json::json!({
			"actor_id": "ssrf-1",
			"name": "tryMetadata",
			"args": []
		}))
		.send()
		.await
		.unwrap()
		.json()
		.await
		.unwrap();

	assert_eq!(res["result"]["status"], 403);
	assert!(
		res["result"]["body"]
			.as_str()
			.unwrap_or("")
			.contains("outbound blocked")
	);

	shard_pool.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_real_workerd_websocket_and_conn_lifecycle() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_websocket_and_conn_lifecycle: workerd binary not built yet");
		return;
	};

	let mut modules = BTreeMap::new();
	modules.insert(
		"index.mjs".to_owned(),
		BundleModule {
			kind: ModuleKind::Js,
			content: r#"
export const actors = {
  chat: {
    state: { connected: [], messages: [] },
    onBeforeConnect(c, params) {
      if (params?.reject) throw new Error("unauthorized");
    },
    onConnect(c, conn) {
      c.state.connected.push(conn.id);
    },
    onWebSocket(c, ws) {
      ws.addEventListener("message", (ev) => {
        c.state.messages.push(ev.data);
      });
    },
    onDisconnect(c, conn) {
      c.state.connected = c.state.connected.filter((id) => id !== conn.id);
    },
    actions: {
      summary(c) {
        return { connected: c.state.connected, messages: c.state.messages };
      },
    },
  },
};
"#
			.to_owned(),
		},
	);
	let bundle = ReleaseBundle {
		main_module: "index.mjs".to_owned(),
		compatibility_date: "2026-12-11".to_owned(),
		compatibility_flags: vec![],
		actors: vec!["chat".to_owned()],
		env: BTreeMap::new(),
		modules,
	};

	let store = Arc::new(BundleStore::new());
	let sha = store.put(bundle).unwrap();
	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-ws", "pool-ws", "tok-ws".to_owned());

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge)).await;
	});

	let ipc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ipc_addr = ipc_probe.local_addr().unwrap();
	drop(ipc_probe);

	let supervisor = WorkerdSupervisor::spawn(&workerd_bin, ipc_addr, bridge_addr)
		.expect("spawn workerd");
	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{ipc_addr}");

	for _ in 0..50 {
		if let Ok(r) = client.get(format!("{base}/health")).send().await {
			if r.status().is_success() {
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}

	let cache_key = format!("ns-ws:pool-ws:{sha}");
	let post = |path: &str, body: Value| {
		let client = client.clone();
		let url = format!("{base}{path}");
		let cache_key = cache_key.clone();
		let sha = sha.clone();
		async move {
			client
				.post(url)
				.header("x-rivet-cache-key", cache_key)
				.header("x-rivet-bundle-sha", sha)
				.header(HEADER_POOL_TOKEN, "tok-ws")
				.header(HEADER_NAMESPACE, "ns-ws")
				.header(HEADER_POOL, "pool-ws")
				.json(&body)
				.send()
				.await
				.unwrap()
		}
	};

	assert!(
		post(
			"/internal/actor/start",
			serde_json::json!({
				"actor_id": "chat-1",
				"actor_name": "chat",
				"is_new": true,
				"capability_token": "cap-chat-1"
			}),
		)
		.await
		.status()
		.is_success()
	);

	// Preflight rejection works
	let rejected = post(
		"/internal/actor/conn-preflight",
		serde_json::json!({
			"actor_id": "chat-1",
			"conn_id": "c-bad",
			"params": { "reject": true }
		}),
	)
	.await;
	assert_eq!(rejected.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

	// Connect + WebSocket open + message + close + disconnect
	assert!(
		post(
			"/internal/actor/conn-open",
			serde_json::json!({ "actor_id": "chat-1", "conn_id": "c-1", "params": {} }),
		)
		.await
		.status()
		.is_success()
	);
	assert!(
		post(
			"/internal/actor/ws-open",
			serde_json::json!({ "actor_id": "chat-1", "conn_id": "c-1" }),
		)
		.await
		.status()
		.is_success()
	);
	assert!(
		post(
			"/internal/actor/ws-message",
			serde_json::json!({
				"actor_id": "chat-1",
				"conn_id": "c-1",
				"kind": "text",
				"data": "hello isolate ws"
			}),
		)
		.await
		.status()
		.is_success()
	);

	let summary: Value = post(
		"/internal/actor/action",
		serde_json::json!({ "actor_id": "chat-1", "name": "summary", "args": [] }),
	)
	.await
	.json()
	.await
	.unwrap();
	assert_eq!(summary["result"]["connected"], serde_json::json!(["c-1"]));
	assert_eq!(
		summary["result"]["messages"],
		serde_json::json!(["hello isolate ws"])
	);

	assert!(
		post(
			"/internal/actor/ws-close",
			serde_json::json!({ "actor_id": "chat-1", "conn_id": "c-1", "code": 1000 }),
		)
		.await
		.status()
		.is_success()
	);
	assert!(
		post(
			"/internal/actor/conn-close",
			serde_json::json!({ "actor_id": "chat-1", "conn_id": "c-1" }),
		)
		.await
		.status()
		.is_success()
	);

	let after: Value = post(
		"/internal/actor/action",
		serde_json::json!({ "actor_id": "chat-1", "name": "summary", "args": [] }),
	)
	.await
	.json()
	.await
	.unwrap();
	assert_eq!(after["result"]["connected"], serde_json::json!([]));

	supervisor.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_control_api_requires_bearer_token() {
	let store = Arc::new(BundleStore::new());
	let bridge = BridgeState::new(store);
	let manager = rivet_workerd_runner::pool_manager::PoolManager::new(
		bridge,
		"http://127.0.0.1:1".to_owned(),
	);
	let app = rivet_workerd_runner::pool_manager::control_router_with_auth(
		manager,
		Some("super-secret-control-token".to_owned()),
	);

	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let task = tokio::spawn(async move {
		let _ = axum::serve(listener, app).await;
	});

	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{addr}");

	let health = client.get(format!("{base}/health")).send().await.unwrap();
	assert_eq!(health.status(), 200);

	let unauth = client.get(format!("{base}/pools")).send().await.unwrap();
	assert_eq!(unauth.status(), 401);

	let wrong = client
		.get(format!("{base}/pools"))
		.header("authorization", "Bearer wrong")
		.send()
		.await
		.unwrap();
	assert_eq!(wrong.status(), 401);

	let ok = client
		.get(format!("{base}/pools"))
		.header("authorization", "Bearer super-secret-control-token")
		.send()
		.await
		.unwrap();
	assert_eq!(ok.status(), 200);

	task.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn e2e_real_workerd_over_unix_domain_socket_bridge() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_over_unix_domain_socket_bridge: workerd binary not built yet");
		return;
	};

	let mut modules = BTreeMap::new();
	modules.insert(
		"index.mjs".to_owned(),
		BundleModule {
			kind: ModuleKind::Js,
			content: r#"
export const actors = {
  udsEcho: {
    actions: {
      echo(c, msg) { return { via: "uds", msg }; },
    },
  },
};
"#
			.to_owned(),
		},
	);
	let bundle = ReleaseBundle {
		main_module: "index.mjs".to_owned(),
		compatibility_date: "2026-12-11".to_owned(),
		compatibility_flags: vec![],
		actors: vec!["udsEcho".to_owned()],
		env: BTreeMap::new(),
		modules,
	};

	let store = Arc::new(BundleStore::new());
	let sha = store.put(bundle).unwrap();
	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-uds", "pool-uds", "tok-uds".to_owned());

	let uds_dir = tempfile::TempDir::new().unwrap();
	let uds_path = uds_dir.path().join("bridge.sock");
	let uds_listener = tokio::net::UnixListener::bind(&uds_path).unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(uds_listener, bridge_router(bridge)).await;
	});

	let ipc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ipc_addr = ipc_probe.local_addr().unwrap();
	drop(ipc_probe);

	let supervisor = WorkerdSupervisor::spawn_with_endpoint(
		&workerd_bin,
		ipc_addr,
		&rivet_workerd_runner::supervisor::BridgeEndpoint::Unix(uds_path),
	)
	.expect("spawn workerd with UDS bridge");

	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{ipc_addr}");
	for _ in 0..50 {
		if let Ok(r) = client.get(format!("{base}/health")).send().await {
			if r.status().is_success() {
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}

	let start = client
		.post(format!("{base}/internal/actor/start"))
		.header("x-rivet-cache-key", format!("ns-uds:pool-uds:{sha}"))
		.header("x-rivet-bundle-sha", &sha)
		.header("x-rivet-pool-token", "tok-uds")
		.header("x-rivet-namespace", "ns-uds")
		.header("x-rivet-pool", "pool-uds")
		.json(&serde_json::json!({
			"actor_id": "uds-1",
			"actor_name": "udsEcho",
			"key": ["k"],
			"is_new": true,
			"capability_token": "cap-uds",
		}))
		.send()
		.await
		.expect("start over UDS bridge");
	assert!(start.status().is_success(), "start status: {}", start.status());

	let res: Value = client
		.post(format!("{base}/internal/actor/action"))
		.header("x-rivet-cache-key", format!("ns-uds:pool-uds:{sha}"))
		.header("x-rivet-bundle-sha", &sha)
		.header("x-rivet-pool-token", "tok-uds")
		.header("x-rivet-namespace", "ns-uds")
		.header("x-rivet-pool", "pool-uds")
		.json(&serde_json::json!({
			"actor_id": "uds-1",
			"name": "echo",
			"args": ["hello-unix-socket"],
		}))
		.send()
		.await
		.unwrap()
		.json()
		.await
		.unwrap();
	assert_eq!(res["result"], serde_json::json!({ "via": "uds", "msg": "hello-unix-socket" }));

	supervisor.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_real_workerd_noisy_neighbor_isolation_and_metrics() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_noisy_neighbor_isolation_and_metrics: workerd binary not built yet");
		return;
	};

	let make_bundle = |actor_name: &str, code: &str| {
		let mut modules = BTreeMap::new();
		modules.insert(
			"index.mjs".to_owned(),
			BundleModule {
				kind: ModuleKind::Js,
				content: code.to_owned(),
			},
		);
		ReleaseBundle {
			main_module: "index.mjs".to_owned(),
			compatibility_date: "2026-12-11".to_owned(),
			compatibility_flags: vec![],
			actors: vec![actor_name.to_owned()],
			env: BTreeMap::new(),
			modules,
		}
	};

	// Bad neighbor: action sleeps past request timeout and another hangs/crashes.
	let bad_bundle = make_bundle(
		"bad",
		r#"
export const actors = {
  bad: {
    actions: {
      hang() { return new Promise((resolve) => setTimeout(resolve, 5000)); },
      crash() { throw new Error("boom from bad tenant"); },
    },
  },
};
"#,
	);
	let good_bundle = make_bundle(
		"good",
		r#"
export const actors = {
  good: {
    actions: {
      ping(c, x) { return { ok: true, x }; },
    },
  },
};
"#,
	);

	let store = Arc::new(BundleStore::new());
	let bad_sha = store.put(bad_bundle).unwrap();
	let good_sha = store.put(good_bundle).unwrap();
	let bridge = BridgeState::new(store);
	bridge.register_pool_token("ns-bad", "pool-bad", "tok-bad".to_owned());
	bridge.register_pool_token("ns-good", "pool-good", "tok-good".to_owned());

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge.clone())).await;
	});

	let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let first_ipc = probe.local_addr().unwrap();
	drop(probe);

	let shard_pool = WorkerdShardPool::spawn(&workerd_bin, first_ipc, 2, bridge_addr)
		.await
		.expect("spawn 2-shard workerd pool");
	let urls = shard_pool.base_urls();
	assert_eq!(urls.len(), 2);

	let short_timeout_client = reqwest::Client::builder()
		.no_proxy()
		.timeout(Duration::from_millis(400))
		.build()
		.unwrap();

	for u in &urls {
		for _ in 0..50 {
			if let Ok(r) = short_timeout_client.get(format!("{u}/health")).send().await {
				if r.status().is_success() {
					break;
				}
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	}

	// Start bad actor on shard 0, good actor on shard 1.
	let start_bad = short_timeout_client
		.post(format!("{}/internal/actor/start", urls[0]))
		.header("x-rivet-cache-key", format!("ns-bad:pool-bad:{bad_sha}"))
		.header("x-rivet-bundle-sha", &bad_sha)
		.header("x-rivet-pool-token", "tok-bad")
		.header("x-rivet-namespace", "ns-bad")
		.header("x-rivet-pool", "pool-bad")
		.json(&serde_json::json!({
			"actor_id": "bad-1",
			"actor_name": "bad",
			"key": ["b"],
			"is_new": true,
			"capability_token": "cap-b",
		}))
		.send()
		.await
		.unwrap();
	assert!(start_bad.status().is_success());

	let start_good = short_timeout_client
		.post(format!("{}/internal/actor/start", urls[1]))
		.header("x-rivet-cache-key", format!("ns-good:pool-good:{good_sha}"))
		.header("x-rivet-bundle-sha", &good_sha)
		.header("x-rivet-pool-token", "tok-good")
		.header("x-rivet-namespace", "ns-good")
		.header("x-rivet-pool", "pool-good")
		.json(&serde_json::json!({
			"actor_id": "good-1",
			"actor_name": "good",
			"key": ["g"],
			"is_new": true,
			"capability_token": "cap-g",
		}))
		.send()
		.await
		.unwrap();
	assert!(start_good.status().is_success());

	// Trigger hanging action + throwing action on bad tenant while good tenant serves concurrently.
	let hang_fut = short_timeout_client
		.post(format!("{}/internal/actor/action", urls[0]))
		.header("x-rivet-cache-key", format!("ns-bad:pool-bad:{bad_sha}"))
		.header("x-rivet-bundle-sha", &bad_sha)
		.header("x-rivet-pool-token", "tok-bad")
		.header("x-rivet-namespace", "ns-bad")
		.header("x-rivet-pool", "pool-bad")
		.json(&serde_json::json!({ "actor_id": "bad-1", "name": "hang", "args": [] }))
		.send();

	let good_fut = async {
		let resp = short_timeout_client
			.post(format!("{}/internal/actor/action", urls[1]))
			.header("x-rivet-cache-key", format!("ns-good:pool-good:{good_sha}"))
			.header("x-rivet-bundle-sha", &good_sha)
			.header("x-rivet-pool-token", "tok-good")
			.header("x-rivet-namespace", "ns-good")
			.header("x-rivet-pool", "pool-good")
			.json(&serde_json::json!({ "actor_id": "good-1", "name": "ping", "args": [42] }))
			.send()
			.await
			.expect("good tenant unaffected");
		resp.json::<Value>().await.expect("decode good tenant json")
	};

	let (hang_res, good_json) = tokio::join!(hang_fut, good_fut);
	assert!(
		hang_res.is_err() || !hang_res.as_ref().unwrap().status().is_success(),
		"expected slow/hanging bad tenant request to fail or time out"
	);
	assert_eq!(good_json["result"], serde_json::json!({ "ok": true, "x": 42 }));

	// Verify /metrics Prometheus exposition on control router.
	let ctrl_bridge = BridgeState::new(Arc::new(BundleStore::new()));
	let manager = rivet_workerd_runner::pool_manager::PoolManager::with_shards(
		ctrl_bridge,
		urls.clone(),
		Duration::from_secs(5),
	);
	let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ctrl_addr = ctrl_listener.local_addr().unwrap();
	let ctrl_task = tokio::spawn(async move {
		let _ = axum::serve(
			ctrl_listener,
			rivet_workerd_runner::pool_manager::control_router(manager),
		)
		.await;
	});
	let metrics_resp = short_timeout_client
		.get(format!("http://{ctrl_addr}/metrics"))
		.send()
		.await
		.unwrap();
	assert_eq!(metrics_resp.status(), 200);
	let metrics_text = metrics_resp.text().await.unwrap();
	assert!(metrics_text.contains("rivet_workerd_active_pools 0"));
	assert!(metrics_text.contains("rivet_workerd_shard_restarts_total"));
	assert!(metrics_text.contains("rivet_workerd_bridge_sql_calls_total"));

	ctrl_task.abort();
	shard_pool.shutdown().await;
	bridge_task.abort();
}

#[tokio::test]
async fn e2e_real_workerd_100_pools_density_and_cold_start_p99() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_real_workerd_100_pools_density_and_cold_start_p99: workerd binary not built yet");
		return;
	};

	const POOL_COUNT: usize = 100;
	let store = Arc::new(BundleStore::with_capacity(256));
	let bridge = BridgeState::new(store.clone());

	let mut pools = Vec::with_capacity(POOL_COUNT);
	for i in 0..POOL_COUNT {
		let mut modules = BTreeMap::new();
		modules.insert(
			"index.mjs".to_owned(),
			BundleModule {
				kind: ModuleKind::Js,
				content: format!(
					"export const actors = {{ tenant: {{ actions: {{ id() {{ return {i}; }} }} }} }};"
				),
			},
		);
		let bundle = ReleaseBundle {
			main_module: "index.mjs".to_owned(),
			compatibility_date: "2026-12-11".to_owned(),
			compatibility_flags: vec![],
			actors: vec!["tenant".to_owned()],
			env: BTreeMap::new(),
			modules,
		};
		let sha = store.put(bundle).unwrap();
		let ns = format!("ns-{i}");
		let pool = format!("pool-{i}");
		let tok = format!("tok-{i}");
		bridge.register_pool_token(&ns, &pool, tok.clone());
		pools.push((i, ns, pool, tok, sha));
	}

	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge)).await;
	});

	let ipc_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let ipc_addr = ipc_probe.local_addr().unwrap();
	drop(ipc_probe);

	let supervisor = WorkerdSupervisor::spawn(&workerd_bin, ipc_addr, bridge_addr)
		.expect("spawn workerd");
	let client = reqwest::Client::builder().no_proxy().build().unwrap();
	let base = format!("http://{ipc_addr}");

	for _ in 0..50 {
		if let Ok(r) = client.get(format!("{base}/health")).send().await {
			if r.status().is_success() {
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}

	let mut cold_start_ms = Vec::with_capacity(POOL_COUNT);
	for (i, ns, pool, tok, sha) in &pools {
		let t0 = std::time::Instant::now();
		let start = client
			.post(format!("{base}/internal/actor/start"))
			.header("x-rivet-cache-key", format!("{ns}:{pool}:{sha}"))
			.header("x-rivet-bundle-sha", sha)
			.header("x-rivet-pool-token", tok)
			.header("x-rivet-namespace", ns)
			.header("x-rivet-pool", pool)
			.json(&serde_json::json!({
				"actor_id": format!("actor-{i}"),
				"actor_name": "tenant",
				"key": [format!("k-{i}")],
				"is_new": true,
				"capability_token": format!("cap-{i}"),
			}))
			.send()
			.await
			.expect("start tenant isolate");
		assert!(start.status().is_success());
		cold_start_ms.push(t0.elapsed().as_secs_f64() * 1000.0);

		let res: Value = client
			.post(format!("{base}/internal/actor/action"))
			.header("x-rivet-cache-key", format!("{ns}:{pool}:{sha}"))
			.header("x-rivet-bundle-sha", sha)
			.header("x-rivet-pool-token", tok)
			.header("x-rivet-namespace", ns)
			.header("x-rivet-pool", pool)
			.json(&serde_json::json!({
				"actor_id": format!("actor-{i}"),
				"name": "id",
				"args": [],
			}))
			.send()
			.await
			.unwrap()
			.json()
			.await
			.unwrap();
		assert_eq!(res["result"], serde_json::json!(i));
	}

	cold_start_ms.sort_by(|a, b| a.total_cmp(b));
	let p50 = cold_start_ms[POOL_COUNT / 2];
	let p99 = cold_start_ms[(POOL_COUNT * 99) / 100];
	eprintln!(
		"[bench] 100 distinct pools in 1 workerd process: cold-start p50={p50:.2}ms p99={p99:.2}ms"
	);
	assert!(p99 < 200.0, "expected 100-pool cold start p99 < 200ms, got {p99:.2}ms");

	supervisor.shutdown().await;
	bridge_task.abort();
}
