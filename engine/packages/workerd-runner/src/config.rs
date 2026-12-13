use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

/// Rivet V8 Isolate Runner supervised over an unmodified `workerd` binary.
#[derive(Debug, Clone, Parser)]
#[command(name = "rivet-workerd-runner", version, about)]
pub struct RunnerCli {
	/// Path to the `workerd` binary.
	#[arg(long, env = "RIVET_WORKERD_BIN", default_value = "workerd")]
	pub workerd_bin: PathBuf,

	/// Control API listen address (`/health`, `/pools`, `/pools/attach`, `/pools/detach`).
	#[arg(long, env = "RIVET_WORKERD_CONTROL_ADDR", default_value = "127.0.0.1:6480")]
	pub control_addr: SocketAddr,

	/// Local HOST_BRIDGE listen address used by `workerd` isolates to call into `sqlite-embedded` and bundle storage.
	#[arg(long, env = "RIVET_WORKERD_BRIDGE_ADDR", default_value = "127.0.0.1:0")]
	pub bridge_addr: SocketAddr,

	/// Local address where `workerd` listens for Dispatcher IPC requests (first shard).
	#[arg(long, env = "RIVET_WORKERD_IPC_ADDR", default_value = "127.0.0.1:6482")]
	pub workerd_ipc_addr: SocketAddr,

	/// Number of independent `workerd` child processes to shard pools across (default: 1).
	#[arg(long, env = "RIVET_WORKERD_SHARDS", default_value_t = 1)]
	pub workerd_shards: usize,

	/// Per-request IPC dispatch timeout in milliseconds for isolate calls.
	#[arg(long, env = "RIVET_WORKERD_REQUEST_TIMEOUT_MS", default_value_t = 30_000)]
	pub request_timeout_ms: u64,

	/// Skip spawning the `workerd` child process (useful when an external `workerd` is already running).
	#[arg(long, env = "RIVET_WORKERD_NO_SPAWN", default_value_t = false)]
	pub no_spawn_workerd: bool,

	/// Optional static startup pool: Rivet Engine endpoint (e.g. `http://127.0.0.1:6420`).
	#[arg(long, env = "RIVET_ENDPOINT")]
	pub endpoint: Option<String>,

	/// Optional static startup pool: Rivet namespace.
	#[arg(long, env = "RIVET_NAMESPACE", default_value = "default")]
	pub namespace: String,

	/// Optional static startup pool: Rivet pool name.
	#[arg(long, env = "RIVET_POOL", default_value = "default")]
	pub pool: String,

	/// Optional static startup pool: Envoy authentication token.
	#[arg(long, env = "RIVET_TOKEN")]
	pub token: Option<String>,

	/// Optional static startup pool: local directory containing ESM bundle files and `manifest.json`.
	#[arg(long, env = "RIVET_WORKERD_BUNDLE_DIR")]
	pub bundle_dir: Option<PathBuf>,

	/// Optional static startup pool: pool version number.
	#[arg(long, env = "RIVET_POOL_VERSION", default_value_t = 1)]
	pub version: u32,
}
