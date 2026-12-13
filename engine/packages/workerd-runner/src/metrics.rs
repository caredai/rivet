use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Global lightweight Prometheus metrics for `rivet-workerd-runner`.
pub struct RunnerMetrics {
	pub isolate_requests_total: AtomicU64,
	pub isolate_errors_total: AtomicU64,
	pub isolate_request_duration_ms_sum: AtomicU64,
	pub bridge_sql_calls_total: AtomicU64,
	pub bridge_sql_duration_ms_sum: AtomicU64,
	pub shard_restarts_total: AtomicU64,
}

static METRICS: RunnerMetrics = RunnerMetrics {
	isolate_requests_total: AtomicU64::new(0),
	isolate_errors_total: AtomicU64::new(0),
	isolate_request_duration_ms_sum: AtomicU64::new(0),
	bridge_sql_calls_total: AtomicU64::new(0),
	bridge_sql_duration_ms_sum: AtomicU64::new(0),
	shard_restarts_total: AtomicU64::new(0),
};

pub fn global_metrics() -> &'static RunnerMetrics {
	&METRICS
}

impl RunnerMetrics {
	pub fn record_isolate_request(&self, elapsed: Duration, ok: bool) {
		self.isolate_requests_total.fetch_add(1, Ordering::Relaxed);
		if !ok {
			self.isolate_errors_total.fetch_add(1, Ordering::Relaxed);
		}
		let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
		self.isolate_request_duration_ms_sum
			.fetch_add(ms, Ordering::Relaxed);
	}

	pub fn record_bridge_sql(&self, elapsed: Duration) {
		self.bridge_sql_calls_total.fetch_add(1, Ordering::Relaxed);
		let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
		self.bridge_sql_duration_ms_sum
			.fetch_add(ms, Ordering::Relaxed);
	}

	pub fn record_shard_restart(&self) {
		self.shard_restarts_total.fetch_add(1, Ordering::Relaxed);
	}

	/// Renders metrics in Prometheus text exposition format (0.0.4).
	pub fn render_prometheus(
		&self,
		active_pools: usize,
		active_actors: usize,
		cached_bundles: usize,
	) -> String {
		let iso_reqs = self.isolate_requests_total.load(Ordering::Relaxed);
		let iso_errs = self.isolate_errors_total.load(Ordering::Relaxed);
		let iso_ms = self.isolate_request_duration_ms_sum.load(Ordering::Relaxed);
		let sql_calls = self.bridge_sql_calls_total.load(Ordering::Relaxed);
		let sql_ms = self.bridge_sql_duration_ms_sum.load(Ordering::Relaxed);
		let restarts = self.shard_restarts_total.load(Ordering::Relaxed);

		format!(
			concat!(
				"# HELP rivet_workerd_active_pools Number of attached pools on this runner.\n",
				"# TYPE rivet_workerd_active_pools gauge\n",
				"rivet_workerd_active_pools {active_pools}\n",
				"# HELP rivet_workerd_active_actors Number of active actors currently registered on HOST_BRIDGE.\n",
				"# TYPE rivet_workerd_active_actors gauge\n",
				"rivet_workerd_active_actors {active_actors}\n",
				"# HELP rivet_workerd_cached_bundles Number of release bundles cached in memory.\n",
				"# TYPE rivet_workerd_cached_bundles gauge\n",
				"rivet_workerd_cached_bundles {cached_bundles}\n",
				"# HELP rivet_workerd_isolate_requests_total Total IPC requests dispatched to workerd isolates.\n",
				"# TYPE rivet_workerd_isolate_requests_total counter\n",
				"rivet_workerd_isolate_requests_total {iso_reqs}\n",
				"# HELP rivet_workerd_isolate_errors_total Total failed IPC requests to workerd isolates.\n",
				"# TYPE rivet_workerd_isolate_errors_total counter\n",
				"rivet_workerd_isolate_errors_total {iso_errs}\n",
				"# HELP rivet_workerd_isolate_request_duration_ms_sum Cumulative duration of isolate IPC requests in milliseconds.\n",
				"# TYPE rivet_workerd_isolate_request_duration_ms_sum counter\n",
				"rivet_workerd_isolate_request_duration_ms_sum {iso_ms}\n",
				"# HELP rivet_workerd_bridge_sql_calls_total Total SQLite operations served over HOST_BRIDGE.\n",
				"# TYPE rivet_workerd_bridge_sql_calls_total counter\n",
				"rivet_workerd_bridge_sql_calls_total {sql_calls}\n",
				"# HELP rivet_workerd_bridge_sql_duration_ms_sum Cumulative duration of HOST_BRIDGE SQLite operations in milliseconds.\n",
				"# TYPE rivet_workerd_bridge_sql_duration_ms_sum counter\n",
				"rivet_workerd_bridge_sql_duration_ms_sum {sql_ms}\n",
				"# HELP rivet_workerd_shard_restarts_total Total unexpected workerd shard restarts.\n",
				"# TYPE rivet_workerd_shard_restarts_total counter\n",
				"rivet_workerd_shard_restarts_total {restarts}\n",
			),
			active_pools = active_pools,
			active_actors = active_actors,
			cached_bundles = cached_bundles,
			iso_reqs = iso_reqs,
			iso_errs = iso_errs,
			iso_ms = iso_ms,
			sql_calls = sql_calls,
			sql_ms = sql_ms,
			restarts = restarts,
		)
	}
}
