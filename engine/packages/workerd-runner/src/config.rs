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

	/// Control API listen address (`/health`, `/metrics`, `/pools`, `/pools/attach`, `/pools/detach`).
	#[arg(long, env = "RIVET_WORKERD_CONTROL_ADDR", default_value = "127.0.0.1:6480")]
	pub control_addr: SocketAddr,

	/// Optional Bearer token required for `/pools*` control API endpoints.
	#[arg(long, env = "RIVET_WORKERD_CONTROL_TOKEN")]
	pub control_token: Option<String>,

	/// Local HOST_BRIDGE TCP listen address (used when `--bridge-uds` is not set).
	#[arg(long, env = "RIVET_WORKERD_BRIDGE_ADDR", default_value = "127.0.0.1:0")]
	pub bridge_addr: SocketAddr,

	/// Optional Unix Domain Socket path for HOST_BRIDGE (preferred over TCP on Linux/macOS).
	#[arg(long, env = "RIVET_WORKERD_BRIDGE_UDS")]
	pub bridge_uds: Option<PathBuf>,

	/// Maximum number of release bundles kept in the in-memory LRU cache.
	#[arg(long, env = "RIVET_WORKERD_MAX_CACHED_BUNDLES", default_value_t = 512)]
	pub max_cached_bundles: usize,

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
