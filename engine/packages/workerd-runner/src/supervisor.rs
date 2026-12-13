use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const DISPATCHER_MJS: &str =
	include_str!("../../../../rivetkit-typescript/packages/workerd-driver/src/dispatcher.mjs");
const ACTOR_SHIM_MJS: &str =
	include_str!("../../../../rivetkit-typescript/packages/workerd-driver/src/actor-shim.mjs");

/// Endpoint where `workerd` connects back to the Rust `HOST_BRIDGE`.
#[derive(Debug, Clone)]
pub enum BridgeEndpoint {
	Tcp(SocketAddr),
	Unix(PathBuf),
}

impl BridgeEndpoint {
	pub fn capnp_address(&self) -> String {
		match self {
			Self::Tcp(addr) => addr.to_string(),
			Self::Unix(path) => format!("unix:{}", path.display()),
		}
	}
}

/// Renders a Cap'n Proto configuration for an unmodified `workerd` process running
/// the Rivet Dispatcher Worker with `workerLoader` and `HOST_BRIDGE`.
pub fn render_workerd_capnp(ipc_addr: SocketAddr, bridge_addr: SocketAddr) -> String {
	render_workerd_capnp_with_endpoint(ipc_addr, &BridgeEndpoint::Tcp(bridge_addr))
}

pub fn render_workerd_capnp_with_endpoint(
	ipc_addr: SocketAddr,
	bridge_endpoint: &BridgeEndpoint,
) -> String {
	let bridge_addr = bridge_endpoint.capnp_address();
	format!(
		r#"using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (
      name = "dispatcher",
      worker = (
        modules = [
          (name = "dispatcher.mjs", esModule = embed "dispatcher.mjs"),
          (name = "actor-shim.mjs", text = embed "actor-shim.mjs"),
        ],
        compatibilityDate = "2026-12-10",
        bindings = [
          (name = "LOADER", workerLoader = (id = "rivet-actors")),
          (name = "HOST_BRIDGE", service = "host-bridge"),
        ],
      ),
    ),
    (
      name = "host-bridge",
      external = (address = "{bridge_addr}", http = ()),
    ),
  ],
  sockets = [
    (name = "ipc", address = "{ipc_addr}", http = (), service = "dispatcher"),
  ],
);
"#
	)
}

/// Supervises the local `workerd serve` child process.
pub struct WorkerdSupervisor {
	_workdir: TempDir,
	child: Child,
}

impl WorkerdSupervisor {
	pub fn spawn(
		workerd_bin: &Path,
		ipc_addr: SocketAddr,
		bridge_addr: SocketAddr,
	) -> Result<Self> {
		Self::spawn_with_endpoint(workerd_bin, ipc_addr, &BridgeEndpoint::Tcp(bridge_addr))
	}

	pub fn spawn_with_endpoint(
		workerd_bin: &Path,
		ipc_addr: SocketAddr,
		bridge_endpoint: &BridgeEndpoint,
	) -> Result<Self> {
		let workdir = TempDir::new().context("create workerd runtime temp dir")?;
		let dir = workdir.path();

		std::fs::write(dir.join("dispatcher.mjs"), DISPATCHER_MJS)
			.context("write dispatcher.mjs")?;
		std::fs::write(dir.join("actor-shim.mjs"), ACTOR_SHIM_MJS)
			.context("write actor-shim.mjs")?;

		let capnp_path: PathBuf = dir.join("workerd.capnp");
		let capnp_src = render_workerd_capnp_with_endpoint(ipc_addr, bridge_endpoint);
		std::fs::write(&capnp_path, capnp_src).context("write workerd.capnp")?;

		tracing::info!(
			bin = %workerd_bin.display(),
			ipc = %ipc_addr,
			bridge = %bridge_endpoint.capnp_address(),
			"spawning workerd child process"
		);

		let child = Command::new(workerd_bin)
			.arg("serve")
			.arg("--experimental")
			.arg(&capnp_path)
			.kill_on_drop(true)
			.spawn()
			.with_context(|| format!("spawn `{}`", workerd_bin.display()))?;

		Ok(Self {
			_workdir: workdir,
			child,
		})
	}

	pub async fn shutdown(mut self) {
		let _ = self.child.start_kill();
		let _ = self.child.wait().await;
	}
}

/// Manages `N` sharded `workerd` child processes with automatic restart on unexpected exit.
pub struct WorkerdShardPool {
	addrs: Vec<SocketAddr>,
	cancel: CancellationToken,
	tasks: Vec<JoinHandle<()>>,
}

impl WorkerdShardPool {
	pub async fn spawn(
		workerd_bin: &Path,
		first_ipc_addr: SocketAddr,
		shards: usize,
		bridge_addr: SocketAddr,
	) -> Result<Self> {
		Self::spawn_with_endpoint(
			workerd_bin,
			first_ipc_addr,
			shards,
			BridgeEndpoint::Tcp(bridge_addr),
		)
		.await
	}

	pub async fn spawn_with_endpoint(
		workerd_bin: &Path,
		first_ipc_addr: SocketAddr,
		shards: usize,
		bridge_endpoint: BridgeEndpoint,
	) -> Result<Self> {
		if shards == 0 {
			bail!("workerd_shards must be >= 1");
		}

		let mut addrs = Vec::with_capacity(shards);
		for i in 0..shards {
			let addr = if i == 0 && first_ipc_addr.port() != 0 {
				first_ipc_addr
			} else {
				let probe = TcpListener::bind("127.0.0.1:0").await?;
				probe.local_addr()?
			};
			addrs.push(addr);
		}

		let cancel = CancellationToken::new();
		let mut tasks = Vec::with_capacity(shards);

		for (shard_idx, ipc_addr) in addrs.iter().copied().enumerate() {
			let bin = workerd_bin.to_path_buf();
			let shard_cancel = cancel.clone();
			let shard_bridge = bridge_endpoint.clone();

			let mut initial = Some(WorkerdSupervisor::spawn_with_endpoint(
				&bin,
				ipc_addr,
				&shard_bridge,
			)?);
			let task = tokio::spawn(async move {
				let mut backoff = Duration::from_millis(200);
				loop {
					let mut sup = match initial.take() {
						Some(s) => s,
						None => match WorkerdSupervisor::spawn_with_endpoint(
							&bin,
							ipc_addr,
							&shard_bridge,
						) {
							Ok(s) => s,
							Err(err) => {
								tracing::error!(shard = shard_idx, ?err, "failed to respawn workerd shard");
								tokio::select! {
									_ = shard_cancel.cancelled() => return,
									_ = tokio::time::sleep(backoff) => {}
								}
								backoff = (backoff * 2).min(Duration::from_secs(2));
								continue;
							}
						},
					};

					tokio::select! {
						_ = shard_cancel.cancelled() => {
							sup.shutdown().await;
							return;
						}
						status = sup.child.wait() => {
							crate::metrics::global_metrics().record_shard_restart();
							tracing::warn!(shard = shard_idx, %ipc_addr, ?status, "workerd shard exited unexpectedly; restarting");
							tokio::select! {
								_ = shard_cancel.cancelled() => return,
								_ = tokio::time::sleep(backoff) => {}
							}
							backoff = (backoff * 2).min(Duration::from_secs(2));
						}
					}
				}
			});
			tasks.push(task);
		}

		Ok(Self {
			addrs,
			cancel,
			tasks,
		})
	}

	pub fn base_urls(&self) -> Vec<String> {
		self.addrs.iter().map(|a| format!("http://{a}")).collect()
	}

	pub async fn shutdown(self) {
		self.cancel.cancel();
		for t in self.tasks {
			let _ = t.await;
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn capnp_config_embeds_dispatcher_and_worker_loader() {
		let cfg = render_workerd_capnp(
			"127.0.0.1:6482".parse().unwrap(),
			"127.0.0.1:6481".parse().unwrap(),
		);
		assert!(cfg.contains("workerLoader = (id = \"rivet-actors\")"));
		assert!(cfg.contains("esModule = embed \"dispatcher.mjs\""));
		assert!(cfg.contains("text = embed \"actor-shim.mjs\""));
		assert!(cfg.contains("address = \"127.0.0.1:6481\""));
		assert!(cfg.contains("address = \"127.0.0.1:6482\""));
	}
}
