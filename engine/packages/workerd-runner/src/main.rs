use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use rivet_workerd_runner::{
	bridge::{BridgeState, bridge_router},
	bundle::{BundleStore, ReleaseBundle},
	config::RunnerCli,
	pool_manager::{AttachPoolRequest, PoolManager, control_router_with_auth},
	supervisor::{BridgeEndpoint, WorkerdShardPool},
};

#[tokio::main]
async fn main() -> Result<()> {
	tracing_subscriber::fmt()
		.with_env_filter(
			EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
		)
		.init();

	let cli = RunnerCli::parse();

	// 1. Start local HOST_BRIDGE server (Unix Domain Socket if configured, else loopback TCP).
	let bundles = Arc::new(BundleStore::with_capacity(cli.max_cached_bundles));
	let bridge_state = BridgeState::new(bundles);
	let bridge_app = bridge_router(bridge_state.clone());

	let (bridge_endpoint, bridge_task) = match cli.bridge_uds.clone() {
		#[cfg(unix)]
		Some(uds_path) => {
			if uds_path.exists() {
				let _ = std::fs::remove_file(&uds_path);
			}
			let uds_listener = tokio::net::UnixListener::bind(&uds_path)
				.with_context(|| format!("bind HOST_BRIDGE UDS on {}", uds_path.display()))?;
			tracing::info!(uds = %uds_path.display(), "HOST_BRIDGE listening on UDS");
			let task = tokio::spawn(async move {
				if let Err(err) = axum::serve(uds_listener, bridge_app).await {
					tracing::error!(?err, "HOST_BRIDGE UDS server failed");
				}
			});
			(BridgeEndpoint::Unix(uds_path), task)
		}
		#[cfg(not(unix))]
		Some(uds_path) => {
			anyhow::bail!("--bridge-uds ({}) is only supported on Unix", uds_path.display());
		}
		None => {
			let bridge_listener = TcpListener::bind(cli.bridge_addr)
				.await
				.with_context(|| format!("bind HOST_BRIDGE on {}", cli.bridge_addr))?;
			let bridge_addr = bridge_listener.local_addr()?;
			tracing::info!(%bridge_addr, "HOST_BRIDGE listening on TCP");
			let task = tokio::spawn(async move {
				if let Err(err) = axum::serve(bridge_listener, bridge_app).await {
					tracing::error!(?err, "HOST_BRIDGE TCP server failed");
				}
			});
			(BridgeEndpoint::Tcp(bridge_addr), task)
		}
	};

	// 2. Spawn unmodified `workerd` process shard pool (unless `--no-spawn-workerd`).
	let (shard_pool, workerd_base_urls) = if cli.no_spawn_workerd {
		tracing::info!("skipping workerd spawn (--no-spawn-workerd)");
		(None, vec![format!("http://{}", cli.workerd_ipc_addr)])
	} else {
		let pool = WorkerdShardPool::spawn_with_endpoint(
			&cli.workerd_bin,
			cli.workerd_ipc_addr,
			cli.workerd_shards,
			bridge_endpoint.clone(),
		)
		.await?;
		let urls = pool.base_urls();
		(Some(pool), urls)
	};

	// 3. Start Control API & PoolManager.
	let pool_manager = PoolManager::with_shards(
		bridge_state,
		workerd_base_urls,
		Duration::from_millis(cli.request_timeout_ms),
	);

	if let (Some(endpoint), Some(bundle_dir)) = (cli.endpoint.clone(), cli.bundle_dir.clone()) {
		let bundle = ReleaseBundle::from_dir(&bundle_dir)?;
		let summary = pool_manager
			.attach_pool(AttachPoolRequest {
				endpoint,
				namespace: cli.namespace.clone(),
				pool_name: cli.pool.clone(),
				token: cli.token.clone(),
				version: cli.version,
				bundle: Some(bundle),
				bundle_url: None,
				bundle_sha256: None,
			})
			.await?;
		tracing::info!(
			namespace = %summary.namespace,
			pool = %summary.pool_name,
			bundle_sha = %summary.bundle_sha,
			actors = ?summary.actors,
			"attached startup pool"
		);
	}

	let control_listener = TcpListener::bind(cli.control_addr)
		.await
		.with_context(|| format!("bind control API on {}", cli.control_addr))?;
	let control_addr = control_listener.local_addr()?;
	tracing::info!(%control_addr, "control API listening");

	let control_app = control_router_with_auth(pool_manager.clone(), cli.control_token.clone());
	let control_task = tokio::spawn(async move {
		if let Err(err) = axum::serve(control_listener, control_app).await {
			tracing::error!(?err, "control API server failed");
		}
	});

	// 4. Wait for shutdown signal and drain cleanly.
	shutdown_signal().await;
	tracing::info!("shutdown signal received, draining pools");

	pool_manager.drain_all().await;
	if let Some(pool) = shard_pool {
		pool.shutdown().await;
	}
	control_task.abort();
	bridge_task.abort();

	tracing::info!("rivet-workerd-runner stopped");
	Ok(())
}

async fn shutdown_signal() {
	let ctrl_c = async {
		let _ = tokio::signal::ctrl_c().await;
	};
	#[cfg(unix)]
	let terminate = async {
		if let Ok(mut sig) =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
		{
			sig.recv().await;
		}
	};
	#[cfg(not(unix))]
	let terminate = std::future::pending::<()>();

	tokio::select! {
		_ = ctrl_c => {},
		_ = terminate => {},
	}
}
