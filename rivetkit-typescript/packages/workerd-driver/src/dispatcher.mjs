// workerd Dispatcher Worker for rivet-workerd-runner.
//
// Receives internal actor lifecycle and data-plane requests from
// rivet-workerd-host, dynamically loads or reuses a per-(namespace, pool,
// release) V8 Isolate via workerd's `workerLoader` binding (`env.LOADER`),
// and forwards the request into that Isolate's injected actor shim.

import actorShimSource from "./actor-shim.mjs";

const HEADER_CACHE_KEY = "x-rivet-cache-key";
const HEADER_BUNDLE_SHA = "x-rivet-bundle-sha";
const HEADER_POOL_TOKEN = "x-rivet-pool-token";
const HEADER_NAMESPACE = "x-rivet-namespace";
const HEADER_POOL = "x-rivet-pool";

export default {
	async fetch(request, env) {
		const url = new URL(request.url);
		if (url.pathname === "/health") {
			return new Response("ok", { status: 200 });
		}

		const cacheKey = request.headers.get(HEADER_CACHE_KEY);
		const bundleSha = request.headers.get(HEADER_BUNDLE_SHA);
		const poolToken = request.headers.get(HEADER_POOL_TOKEN);
		const namespace = request.headers.get(HEADER_NAMESPACE) ?? "";
		const pool = request.headers.get(HEADER_POOL) ?? "";

		if (!cacheKey || !bundleSha || !poolToken) {
			return Response.json(
				{
					error: "missing required dispatch headers (x-rivet-cache-key, x-rivet-bundle-sha, x-rivet-pool-token)",
				},
				{ status: 400 },
			);
		}

		const worker = env.LOADER.get(cacheKey, async () => {
			const bundleResp = await env.HOST_BRIDGE.fetch(
				`http://host-bridge/bridge/bundles/${encodeURIComponent(bundleSha)}`,
				{
					headers: {
						"x-rivet-pool-token": poolToken,
						"x-rivet-namespace": namespace,
						"x-rivet-pool": pool,
					},
				},
			);

			if (!bundleResp.ok) {
				const detail = await bundleResp.text();
				throw new Error(
					`failed to fetch bundle ${bundleSha}: HTTP ${bundleResp.status}: ${detail}`,
				);
			}

			const bundle = await bundleResp.json();
			const userMain = bundle.main_module || "index.mjs";
			const modules = {
				"__rivet_actor_shim.mjs": { js: actorShimSource },
			};

			for (const [name, mod] of Object.entries(bundle.modules || {})) {
				const targetName = name === userMain ? "__user_entry.mjs" : name;
				if (mod.kind === "text") {
					modules[targetName] = { text: mod.content };
				} else if (mod.kind === "json") {
					modules[targetName] = { json: mod.content };
				} else if (mod.kind === "cjs") {
					modules[targetName] = { cjs: mod.content };
				} else {
					modules[targetName] = { js: mod.content };
				}
			}

			const compatibilityFlags = Array.isArray(bundle.compatibility_flags)
				? bundle.compatibility_flags
				: ["nodejs_compat"];

			return {
				compatibilityDate: bundle.compatibility_date || "2026-12-11",
				compatibilityFlags,
				mainModule: "__rivet_actor_shim.mjs",
				modules,
				env: {
					HOST_BRIDGE: env.HOST_BRIDGE,
					RIVET_POOL_TOKEN: poolToken,
					RIVET_NAMESPACE: namespace,
					RIVET_POOL: pool,
					RIVET_BUNDLE_SHA: bundleSha,
					...(bundle.env || {}),
				},
				// Block raw outbound network access by default; outbound fetches
				// route through HOST_BRIDGE's SSRF-filtered egress proxy if enabled.
				globalOutbound: env.OUTBOUND_PROXY ?? null,
			};
		});

		const entrypoint = worker.getEntrypoint();
		return entrypoint.fetch(request);
	},
};
