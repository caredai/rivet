use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rivet_workerd_runner::bridge::{BridgeState, bridge_router};
use rivet_workerd_runner::bundle::{BundleModule, BundleStore, ModuleKind, ReleaseBundle};
use rivet_workerd_runner::pool_manager::{AttachPoolRequest, PoolManager};
use rivet_workerd_runner::supervisor::WorkerdSupervisor;
use rivetkit_client::{Client, ClientConfig, EncodingKind, GetOrCreateOptions, TransportKind};
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::process::Command;

fn find_workerd_binary() -> Option<PathBuf> {
	if let Ok(path) = std::env::var("RIVET_WORKERD_BIN") {
		let p = PathBuf::from(path);
		if p.is_file() {
			return Some(p);
		}
	}
	let local = PathBuf::from(
		"/Users/ridewindx/Code/frameworks/workerd/bazel-bin/src/workerd/server/workerd",
	);
	local.is_file().then_some(local)
}

fn find_rivet_engine_binary() -> Option<PathBuf> {
	if let Ok(path) = std::env::var("RIVET_ENGINE_BIN") {
		let p = PathBuf::from(path);
		if p.is_file() {
			return Some(p);
		}
	}
	let local = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join("../../../target/debug/rivet-engine");
	local.is_file().then_some(local)
}

async fn free_port() -> u16 {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	listener.local_addr().unwrap().port()
}

fn sqlite_notes_bundle() -> ReleaseBundle {
	let mut modules = BTreeMap::new();
	modules.insert(
		"index.mjs".to_owned(),
		BundleModule {
			kind: ModuleKind::Js,
			content: r#"
export const actors = {
  notes: {
    state: { wakeCount: 0 },
    async onWake(c) {
      c.state.wakeCount += 1;
      await c.db.execute(
        "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)"
      );
    },
    async onRequest(c, req) {
      const url = new URL(req.url);
      if (url.pathname.endsWith("/ping")) {
        return Response.json({ pong: true, wakeCount: c.state.wakeCount });
      }
      return new Response("not found", { status: 404 });
    },
    actions: {
      async addNote(c, text) {
        await c.db.execute("INSERT INTO notes (body) VALUES (?)", [text]);
        const res = await c.db.query("SELECT COUNT(*) FROM notes");
        return { count: res.rows[0][0], wakeCount: c.state.wakeCount };
      },
      async listNotes(c) {
        const res = await c.db.query("SELECT body FROM notes ORDER BY id ASC");
        return {
          items: res.rows.map((r) => r[0]),
          wakeCount: c.state.wakeCount,
        };
      },
      async kvRoundTrip(c, key, value) {
        await c.kv.put(key, value);
        const got = await c.kv.get(key);
        return { got };
      },
      async queueRoundTrip(c, name, payload) {
        await c.queue.send(name, payload);
        const msg = await c.queue.next({ names: [name], timeoutMs: 2000 });
        return { msg };
      },
      async scheduleNote(c, delayMs, text) {
        const eventId = await c.schedule.after(delayMs, "addNote", text);
        return { eventId };
      },
      async triggerSleep(c) {
        await c.sleep();
        return { sleeping: true };
      },
    },
  },
};
"#
			.to_owned(),
		},
	);

	ReleaseBundle {
		main_module: "index.mjs".to_owned(),
		compatibility_date: "2026-12-10".to_owned(),
		compatibility_flags: vec![],
		actors: vec!["notes".to_owned()],
		env: BTreeMap::new(),
		modules,
	}
}

#[tokio::test]
async fn e2e_three_way_rivet_engine_workerd_runner_depot_sqlite() {
	let Some(workerd_bin) = find_workerd_binary() else {
		eprintln!("skipping e2e_three_way: workerd binary not found");
		return;
	};
	let Some(engine_bin) = find_rivet_engine_binary() else {
		eprintln!("skipping e2e_three_way: rivet-engine binary not built yet");
		return;
	};

	// 1. Spawn real rivet-engine with local FileSystem object store (no external S3).
	let engine_dir = TempDir::new().unwrap();
	let log_dir = engine_dir.path().join("depot-log");
	let obj_dir = engine_dir.path().join("objects");
	std::fs::create_dir_all(&log_dir).unwrap();
	std::fs::create_dir_all(&obj_dir).unwrap();

	let guard_port = free_port().await;
	let peer_port = free_port().await;
	let metrics_port = free_port().await;
	let admin_token = "e2e-admin-token";

	// Start a mock `cared-controller` WakePool webhook listener that dynamically attaches
	// `cold-isolate-pool` on demand when Pegboard reports no capacity.
	let wake_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let wake_addr = wake_listener.local_addr().unwrap();
	let wake_url = format!("http://{wake_addr}/internal/wake-pool");
	let wake_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
	let wake_pool_manager_slot: Arc<tokio::sync::RwLock<Option<PoolManager>>> =
		Arc::new(tokio::sync::RwLock::new(None));

	let mut engine_child = Command::new(&engine_bin)
		.env("RIVET__AUTH__ADMIN_TOKEN", admin_token)
		.env("RIVET_WAKE_POOL_WEBHOOK_URL", &wake_url)
		.env("RIVET_WAKE_POOL_WAIT_MS", "8000")
		.env("RIVET__GUARD__HOST", "127.0.0.1")
		.env("RIVET__GUARD__PORT", guard_port.to_string())
		.env("RIVET__API_PEER__HOST", "127.0.0.1")
		.env("RIVET__API_PEER__PORT", peer_port.to_string())
		.env("RIVET__METRICS__HOST", "127.0.0.1")
		.env("RIVET__METRICS__PORT", metrics_port.to_string())
		.env("RIVET__STORAGE__LOG_DIRECTORY", &log_dir)
		.env("RIVET__OBJECT_STORAGE__PRIMARY__FILE_SYSTEM__PATH", &obj_dir)
		.env("RIVET__STORAGE__BALANCING__ENABLED", "false")
		.env("RIVET__STORAGE__AUTO_PROVISION_PARTITIONS", "1")
		.env("RIVET__STORAGE__COLD_STORE__DISK_CACHE_BYTES", "0")
		.env("RIVET__STORAGE__WRITE_TO_COLD_AFTER_MS", "5000")
		.env("RIVET__STORAGE__STOP_TIMEOUT_MS", "6000")
		.env("RIVET__STORAGE__STOP_TEARDOWN_MS", "2000")
		.env("RIVET__PEGBOARD__NODE_LOST_THRESHOLD", "7000")
		.env("RIVET__RUNTIME__WORKER_SHUTDOWN_DURATION", "1")
		.env("RIVET__RUNTIME__GUARD_SHUTDOWN_DURATION", "1")
		.env("RIVET__RUNTIME__FORCE_SHUTDOWN_DURATION", "10")
		.kill_on_drop(true)
		.spawn()
		.expect("spawn rivet-engine");

	let engine_endpoint = format!("http://127.0.0.1:{guard_port}");
	let http = reqwest::Client::builder().no_proxy().build().unwrap();

	// Wait for rivet-engine Guard /health, then wait for Depot tablet to open.
	let mut engine_ready = false;
	for _ in 0..150 {
		if let Ok(r) = http.get(format!("{engine_endpoint}/health")).send().await {
			if r.status().is_success() {
				engine_ready = true;
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert!(engine_ready, "rivet-engine did not become ready on {engine_endpoint}");

	// Wait until Pegboard + Depot tablet are serving API requests (`GET /namespaces`).
	let mut ns_ready = false;
	for _ in 0..150 {
		if let Ok(r) = http
			.get(format!("{engine_endpoint}/namespaces"))
			.header("authorization", format!("Bearer {admin_token}"))
			.send()
			.await
		{
			if r.status().is_success() {
				ns_ready = true;
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert!(ns_ready, "rivet-engine API did not become ready on {engine_endpoint}");

	// 2. Start HOST_BRIDGE + real workerd binary.
	let bundles = Arc::new(BundleStore::new());
	let bridge = BridgeState::new(bundles);
	let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bridge_addr = bridge_listener.local_addr().unwrap();
	let bridge_router_state = bridge.clone();
	let bridge_task = tokio::spawn(async move {
		let _ = axum::serve(bridge_listener, bridge_router(bridge_router_state)).await;
	});

	let ipc_port = free_port().await;
	let ipc_addr = format!("127.0.0.1:{ipc_port}").parse().unwrap();
	let supervisor = WorkerdSupervisor::spawn(&workerd_bin, ipc_addr, bridge_addr)
		.expect("spawn workerd");

	let workerd_url = format!("http://{ipc_addr}");
	for _ in 0..50 {
		if let Ok(r) = http.get(format!("{workerd_url}/health")).send().await {
			if r.status().is_success() {
				break;
			}
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}

	// 3. Attach `isolate-pool` over real Pegboard Envoy WebSocket to rivet-engine.
	let pool_manager = PoolManager::new(bridge, workerd_url);
	*wake_pool_manager_slot.write().await = Some(pool_manager.clone());

	let wake_hits_srv = wake_hits.clone();
	let wake_pm_srv = wake_pool_manager_slot.clone();
	let wake_engine_ep = engine_endpoint.clone();
	let wake_admin_tok = admin_token.to_owned();
	let wake_app = axum::Router::new().route(
		"/internal/wake-pool",
		axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
			let hits = wake_hits_srv.clone();
			let pm_slot = wake_pm_srv.clone();
			let ep = wake_engine_ep.clone();
			let tok = wake_admin_tok.clone();
			async move {
				hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				let ns = body["rivet_namespace"].as_str().unwrap_or("default").to_owned();
				let pool = body["pool_name"].as_str().unwrap_or("").to_owned();
				if pool == "cold-isolate-pool" {
					if let Some(pm) = pm_slot.read().await.clone() {
						let _ = pm
							.attach_pool(AttachPoolRequest {
								endpoint: ep,
								namespace: ns,
								pool_name: pool,
								token: Some(tok),
								version: 1,
								bundle: Some(sqlite_notes_bundle()),
								bundle_url: None,
								bundle_sha256: None,
							})
							.await;
					}
				}
				axum::http::StatusCode::OK
			}
		}),
	);
	let wake_task = tokio::spawn(async move {
		let _ = axum::serve(wake_listener, wake_app).await;
	});
	let summary = pool_manager
		.attach_pool(AttachPoolRequest {
			endpoint: engine_endpoint.clone(),
			namespace: "default".to_owned(),
			pool_name: "isolate-pool".to_owned(),
			token: Some(admin_token.to_owned()),
			version: 1,
			bundle: Some(sqlite_notes_bundle()),
			bundle_url: None,
			bundle_sha256: None,
		})
		.await
		.expect("attach isolate-pool");
	assert_eq!(summary.actors, vec!["notes".to_owned()]);

	// Give Envoy WS handshake + Pegboard pool registration a moment to settle.
	tokio::time::sleep(Duration::from_millis(1500)).await;

	// 4. Call the actor via official `rivetkit-client` through rivet-engine Guard!
	let client = Client::new(
		ClientConfig::new(&engine_endpoint)
			.token(admin_token)
			.namespace("default")
			.pool_name("isolate-pool")
			.encoding(EncodingKind::Json)
			.transport(TransportKind::WebSocket)
			.disable_metadata_lookup(true),
	);
	let handle = client
		.get_or_create("notes", vec!["room-1".into()], GetOrCreateOptions::default())
		.expect("create actor handle");

	let r1: Value = handle
		.action("addNote", vec![serde_json::json!("hello-depot")])
		.await
		.expect("addNote #1");
	assert_eq!(r1["count"], 1);

	let r2: Value = handle
		.action("addNote", vec![serde_json::json!("from-workerd-isolate")])
		.await
		.expect("addNote #2");
	assert_eq!(r2["count"], 2);

	let listed: Value = handle
		.action("listNotes", Vec::<Value>::new())
		.await
		.expect("listNotes before sleep");
	assert_eq!(
		listed["items"],
		serde_json::json!(["hello-depot", "from-workerd-isolate"])
	);

	// 5. Verify KV, Queue, and Schedule (alarm wake across sleep!).
	let kv_res: Value = handle
		.action("kvRoundTrip", vec![serde_json::json!("meta"), serde_json::json!({"ok": true})])
		.await
		.expect("kvRoundTrip");
	assert_eq!(kv_res["got"], serde_json::json!({"ok": true}));

	let q_res: Value = handle
		.action("queueRoundTrip", vec![serde_json::json!("jobs"), serde_json::json!({"task": "reindex"})])
		.await
		.expect("queueRoundTrip");
	assert_eq!(q_res["msg"]["name"], "jobs");
	assert_eq!(q_res["msg"]["body"], serde_json::json!({"task": "reindex"}));

	// Schedule an action 300ms in the future, then immediately sleep!
	let sched_res: Value = handle
		.action("scheduleNote", vec![serde_json::json!(300), serde_json::json!("from-alarm")])
		.await
		.expect("scheduleNote");
	assert!(sched_res["eventId"].as_str().is_some());

	// Trigger sleep (tears down actor in Isolate), wait for alarm to wake & run addNote!
	let _: Value = handle
		.action("triggerSleep", Vec::<Value>::new())
		.await
		.expect("triggerSleep");
	tokio::time::sleep(Duration::from_millis(1200)).await;

	let after_wake: Value = handle
		.action("listNotes", Vec::<Value>::new())
		.await
		.expect("listNotes after wake");
	assert_eq!(
		after_wake["items"],
		serde_json::json!(["hello-depot", "from-workerd-isolate", "from-alarm"])
	);
	assert!(
		after_wake["wakeCount"].as_i64().unwrap_or(0) >= 2,
		"expected actor to wake again from Depot, got: {after_wake}"
	);

	// Verify Raw HTTP (onRequest) via rivetkit-client handle.fetch!
	let http_resp = handle
		.fetch(
			"/ping",
			reqwest::Method::GET,
			reqwest::header::HeaderMap::new(),
			None,
		)
		.await
		.expect("raw HTTP fetch /ping");
	assert_eq!(http_resp.status(), 200);
	let ping_json: Value = http_resp.json().await.expect("parse ping json");
	assert_eq!(ping_json["pong"], true);

	// 5b. Quick SQLite write/read latency benchmark over HOST_BRIDGE -> Depot SQLite.
	let bench_start = std::time::Instant::now();
	for i in 0..25 {
		let _: Value = handle
			.action("addNote", vec![serde_json::json!(format!("bench-{i}"))])
			.await
			.expect("bench addNote");
	}
	let bench_elapsed = bench_start.elapsed();
	let after_bench: Value = handle
		.action("listNotes", Vec::<Value>::new())
		.await
		.expect("listNotes after bench");
	assert_eq!(after_bench["items"].as_array().unwrap().len(), 28);
	eprintln!(
		"[bench] workerd isolate -> HOST_BRIDGE -> Depot SQLite: 25 INSERTs in {:?} ({:.2} ms/op)",
		bench_elapsed,
		bench_elapsed.as_secs_f64() * 1000.0 / 25.0
	);

	// 5c. Dual-Runner coexistence: attach a Native Rust Runner (`native-pool`) to the SAME rivet-engine!
	let mut native_registry = rivetkit_core::CoreRegistry::new();
	let native_cfg = rivetkit_core::ActorConfig {
		has_state: false,
		has_database: false,
		..rivetkit_core::ActorConfig::default()
	};
	native_registry.register(
		"nativeCounter",
		rivetkit_core::ActorFactory::new(native_cfg, |mut start| {
			Box::pin(async move {
				let mut count: i64 = 0;
				while let Some(ev) = start.events.recv().await {
					match ev {
						rivetkit_core::ActorEvent::Action { name, reply, .. } => {
							if name == "inc" {
								count += 1;
							}
							let mut buf = Vec::new();
							ciborium::into_writer(
								&serde_json::json!({ "runner": "native", "count": count }),
								&mut buf,
							)
							.unwrap();
							reply.send(Ok(buf));
						}
						rivetkit_core::ActorEvent::RunGracefulCleanup { reply, .. }
						| rivetkit_core::ActorEvent::ConnectionPreflight { reply, .. }
						| rivetkit_core::ActorEvent::ConnectionOpen { reply, .. }
						| rivetkit_core::ActorEvent::SubscribeRequest { reply, .. }
						| rivetkit_core::ActorEvent::DisconnectConn { reply, .. }
						| rivetkit_core::ActorEvent::RunWake { reply, .. } => {
							reply.send(Ok(()));
						}
						rivetkit_core::ActorEvent::SerializeState { reply, .. } => {
							reply.send(Ok(vec![]));
						}
						_ => {}
					}
				}
				Ok(())
			})
		}),
	);

	let native_cancel = tokio_util::sync::CancellationToken::new();
	let native_cancel_clone = native_cancel.clone();
	let native_cfg_serve = rivetkit_core::ServeConfig {
		version: 1,
		endpoint: engine_endpoint.clone(),
		token: Some(admin_token.to_owned()),
		namespace: "default".to_owned(),
		pool_name: "native-pool".to_owned(),
		engine_spawn: rivetkit_core::EngineSpawnMode::Never,
		..rivetkit_core::ServeConfig::default()
	};
	let native_task = tokio::spawn(async move {
		let _ = native_registry
			.serve_with_config(native_cfg_serve, native_cancel_clone)
			.await;
	});
	tokio::time::sleep(Duration::from_millis(800)).await;

	let native_client = Client::new(
		ClientConfig::new(&engine_endpoint)
			.token(admin_token)
			.namespace("default")
			.pool_name("native-pool")
			.encoding(EncodingKind::Json)
			.transport(TransportKind::WebSocket)
			.disable_metadata_lookup(true),
	);
	let native_handle = native_client
		.get_or_create("nativeCounter", vec!["n-1".into()], GetOrCreateOptions::default())
		.expect("create native actor handle");
	let n1: Value = native_handle
		.action("inc", Vec::<Value>::new())
		.await
		.expect("native inc #1");
	assert_eq!(n1, serde_json::json!({ "runner": "native", "count": 1 }));

	// Confirm isolate-pool is still healthy alongside native-pool on the same rivet-engine.
	let ping_again = handle
		.fetch(
			"/ping",
			reqwest::Method::GET,
			reqwest::header::HeaderMap::new(),
			None,
		)
		.await
		.expect("isolate ping alongside native runner");
	assert_eq!(ping_again.status(), 200);

	// 5d. Verify internal `/internal/pools/{pool}/activity` endpoint for idle reaping.
	let activity: Value = http
		.get(format!(
			"{engine_endpoint}/internal/pools/isolate-pool/activity?namespace=default"
		))
		.header("authorization", format!("Bearer {admin_token}"))
		.send()
		.await
		.expect("GET /internal/pools/isolate-pool/activity")
		.json()
		.await
		.expect("decode pool activity JSON");
	assert_eq!(activity["pool"], "isolate-pool");
	assert!(
		activity["active_runner_count"].as_u64().unwrap_or(0) >= 1,
		"expected active_runner_count >= 1, got {activity}"
	);
	assert!(
		activity["active_actor_count"].as_u64().unwrap_or(0) >= 1,
		"expected active_actor_count >= 1, got {activity}"
	);

	// 5e. Verify serverless scale-from-zero via Pegboard `WakePool` webhook on `cold-isolate-pool`!
	let cold_client = Client::new(
		ClientConfig::new(&engine_endpoint)
			.token(admin_token)
			.namespace("default")
			.pool_name("cold-isolate-pool")
			.encoding(EncodingKind::Json)
			.transport(TransportKind::WebSocket)
			.disable_metadata_lookup(true),
	);
	let cold_handle = cold_client
		.get_or_create("notes", vec!["cold-room".into()], GetOrCreateOptions::default())
		.expect("create cold pool actor handle");
	let cold_res: Value = cold_handle
		.action("addNote", vec![serde_json::json!("woken-from-zero")])
		.await
		.expect("cold pool woke via WakePool webhook");
	assert_eq!(cold_res["count"], 1);
	assert!(
		wake_hits.load(std::sync::atomic::Ordering::SeqCst) >= 1,
		"expected WakePool webhook to fire at least once"
	);

	// 6. Graceful drain & shutdown.
	wake_task.abort();
	native_cancel.cancel();
	let _ = native_task.await;
	pool_manager.drain_all().await;
	supervisor.shutdown().await;
	bridge_task.abort();
	let _ = engine_child.start_kill();
	let _ = engine_child.wait().await;
}
