use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use rivet_workerd_runner::{
	bridge::{BridgeState, bridge_router},
	bundle::{BundleStore, ReleaseBundle},
	config::RunnerCli,
	pool_manager::{AttachPoolRequest, PoolManager, control_router},
	supervisor::WorkerdSupervisor,
};

#[tokio::main]
async fn main() -> Result<()> {
	tracing_subscriber::fmt()
		.with_env_filter(
			EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
		)
		.init();

	let cli = RunnerCli::parse();

	// 1. Start local HOST_BRIDGE server for workerd isolates.
	let bundles = Arc::new(BundleStore::new());
	let bridge_state = BridgeState::new(bundles);
	let bridge_listener = TcpListener::bind(cli.bridge_addr)
		.await
		.with_context(|| format!("bind HOST_BRIDGE on {}", cli.bridge_addr))?;
	let bridge_addr = bridge_listener.local_addr()?;
	tracing::info!(%bridge_addr, "HOST_BRIDGE listening");

	let bridge_app = bridge_router(bridge_state.clone());
	let bridge_task = tokio::spawn(async move {
		if let Err(err) = axum::serve(bridge_listener, bridge_app).await {
			tracing::error!(?err, "HOST_BRIDGE server failed");
		}
	});

	// 2. Spawn unmodified `workerd` process (unless `--no-spawn-workerd`).
	let supervisor = if cli.no_spawn_workerd {
		tracing::info!("skipping workerd spawn (--no-spawn-workerd)");
		None
	} else {
		Some(WorkerdSupervisor::spawn(
			&cli.workerd_bin,
			cli.workerd_ipc_addr,
			bridge_addr,
		)?)
	};

	// 3. Start Control API & PoolManager.
	let workerd_base_url = format!("http://{}", cli.workerd_ipc_addr);
	let pool_manager = PoolManager::new(bridge_state, workerd_base_url);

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

	let control_app = control_router(pool_manager.clone());
	let control_task = tokio::spawn(async move {
		if let Err(err) = axum::serve(control_listener, control_app).await {
			tracing::error!(?err, "control API server failed");
		}
	});

	// 4. Wait for shutdown signal and drain cleanly.
	shutdown_signal().await;
	tracing::info!("shutdown signal received, draining pools");

	pool_manager.drain_all().await;
	if let Some(sup) = supervisor {
		sup.shutdown().await;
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
