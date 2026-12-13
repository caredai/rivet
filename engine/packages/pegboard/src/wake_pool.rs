use std::collections::HashMap;
use std::sync::{LazyLock, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde::Serialize;

const DEFAULT_WAIT_MS: u64 = 5_000;
const DEFAULT_DEBOUNCE_MS: u64 = 1_000;
const POLL_INTERVAL_MS: u64 = 100;

struct WakePoolConfig {
	url: String,
	token: Option<String>,
	wait_timeout: Duration,
	debounce: Duration,
	client: reqwest::Client,
}

static CONFIG: OnceLock<Option<WakePoolConfig>> = OnceLock::new();
static LAST_SENT: LazyLock<Mutex<HashMap<(String, String), Instant>>> =
	LazyLock::new(|| Mutex::new(HashMap::new()));

fn config() -> Option<&'static WakePoolConfig> {
	CONFIG
		.get_or_init(|| {
			let url = std::env::var("RIVET_WAKE_POOL_WEBHOOK_URL")
				.ok()
				.map(|s| s.trim().to_owned())
				.filter(|s| !s.is_empty())?;
			let token = std::env::var("RIVET_WAKE_POOL_WEBHOOK_TOKEN")
				.ok()
				.map(|s| s.trim().to_owned())
				.filter(|s| !s.is_empty());
			let wait_ms = std::env::var("RIVET_WAKE_POOL_WAIT_MS")
				.ok()
				.and_then(|s| s.parse::<u64>().ok())
				.unwrap_or(DEFAULT_WAIT_MS);
			let debounce_ms = std::env::var("RIVET_WAKE_POOL_DEBOUNCE_MS")
				.ok()
				.and_then(|s| s.parse::<u64>().ok())
				.unwrap_or(DEFAULT_DEBOUNCE_MS);
			let client = reqwest::Client::builder()
				.timeout(Duration::from_secs(3))
				.build()
				.unwrap_or_else(|_| reqwest::Client::new());
			tracing::info!(
				url = %url,
				wait_ms,
				debounce_ms,
				"pegboard WakePool webhook enabled"
			);
			Some(WakePoolConfig {
				url,
				token,
				wait_timeout: Duration::from_millis(wait_ms),
				debounce: Duration::from_millis(debounce_ms),
				client,
			})
		})
		.as_ref()
}

/// Returns `true` when `RIVET_WAKE_POOL_WEBHOOK_URL` is configured.
pub fn is_enabled() -> bool {
	config().is_some()
}

pub fn wait_timeout() -> Duration {
	config()
		.map(|c| c.wait_timeout)
		.unwrap_or_else(|| Duration::from_millis(DEFAULT_WAIT_MS))
}

pub fn poll_interval() -> Duration {
	Duration::from_millis(POLL_INTERVAL_MS)
}

#[derive(Serialize)]
struct WakePoolPayload<'a> {
	rivet_namespace: &'a str,
	pool_name: &'a str,
	actor_name: &'a str,
	reason: &'a str,
	desired_delta: u32,
}

/// Fires a deduplicated, fire-and-retry HTTP POST to the configured `WakePool` webhook
/// whenever an actor awaits placement on a pool with no available envoy capacity.
pub fn notify_wake_pool(namespace: &str, pool_name: &str, actor_name: &str, reason: &'static str) {
	let Some(cfg) = config() else {
		return;
	};

	let key = (namespace.to_owned(), pool_name.to_owned());
	let now = Instant::now();
	{
		let mut guard = LAST_SENT.lock();
		if let Some(prev) = guard.get(&key) {
			if now.duration_since(*prev) < cfg.debounce {
				return;
			}
		}
		guard.insert(key, now);
	}

	let ns = namespace.to_owned();
	let pool = pool_name.to_owned();
	let actor = actor_name.to_owned();

	tokio::spawn(async move {
		let payload = WakePoolPayload {
			rivet_namespace: &ns,
			pool_name: &pool,
			actor_name: &actor,
			reason,
			desired_delta: 1,
		};

		let mut backoff = Duration::from_millis(150);
		for attempt in 1..=3 {
			let mut req = cfg.client.post(&cfg.url).json(&payload);
			if let Some(tok) = &cfg.token {
				req = req.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
			}
			match req.send().await {
				Ok(resp) if resp.status().is_success() => {
					tracing::debug!(
						namespace = %ns,
						pool = %pool,
						actor = %actor,
						reason,
						attempt,
						"WakePool webhook delivered"
					);
					return;
				}
				Ok(resp) => {
					tracing::warn!(
						namespace = %ns,
						pool = %pool,
						status = %resp.status(),
						attempt,
						"WakePool webhook returned non-success status"
					);
				}
				Err(err) => {
					tracing::warn!(
						namespace = %ns,
						pool = %pool,
						?err,
						attempt,
						"WakePool webhook request failed"
					);
				}
			}
			tokio::time::sleep(backoff).await;
			backoff *= 2;
		}
	});
}
