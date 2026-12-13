use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tempfile::TempDir;
use tokio::process::{Child, Command};

const DISPATCHER_MJS: &str =
	include_str!("../../../../rivetkit-typescript/packages/workerd-driver/src/dispatcher.mjs");
const ACTOR_SHIM_MJS: &str =
	include_str!("../../../../rivetkit-typescript/packages/workerd-driver/src/actor-shim.mjs");

/// Renders a Cap'n Proto configuration for an unmodified `workerd` process running
/// the Rivet Dispatcher Worker with `workerLoader` and `HOST_BRIDGE`.
pub fn render_workerd_capnp(ipc_addr: SocketAddr, bridge_addr: SocketAddr) -> String {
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
        compatibilityDate = "2026-12-11",
        compatibilityFlags = ["nodejs_compat"],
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
		let workdir = TempDir::new().context("create workerd runtime temp dir")?;
		let dir = workdir.path();

		std::fs::write(dir.join("dispatcher.mjs"), DISPATCHER_MJS)
			.context("write dispatcher.mjs")?;
		std::fs::write(dir.join("actor-shim.mjs"), ACTOR_SHIM_MJS)
			.context("write actor-shim.mjs")?;

		let capnp_path: PathBuf = dir.join("workerd.capnp");
		let capnp_src = render_workerd_capnp(ipc_addr, bridge_addr);
		std::fs::write(&capnp_path, capnp_src).context("write workerd.capnp")?;

		tracing::info!(
			bin = %workerd_bin.display(),
			ipc = %ipc_addr,
			bridge = %bridge_addr,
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
