// workerd Dispatcher Worker for rivet-workerd-runner.
//
// Receives internal actor lifecycle and data-plane requests from
// rivet-workerd-host, dynamically loads or reuses a per-(namespace, pool,
// release) V8 Isolate via workerd's `workerLoader` binding (`env.LOADER`),
// and forwards the request into that Isolate's injected actor shim.
//
// Also exports `OutboundProxy` (`WorkerEntrypoint`), bound as each Dynamic
// Worker's `globalOutbound` so all tenant `fetch()` calls pass through
// `HOST_BRIDGE /bridge/outbound` for DNS + IP SSRF filtering.

import { WorkerEntrypoint } from "cloudflare:workers";
import actorShimSource from "./actor-shim.mjs";

const HEADER_CACHE_KEY = "x-rivet-cache-key";
const HEADER_BUNDLE_SHA = "x-rivet-bundle-sha";
const HEADER_POOL_TOKEN = "x-rivet-pool-token";
const HEADER_NAMESPACE = "x-rivet-namespace";
const HEADER_POOL = "x-rivet-pool";

function bytesToBase64(bytes) {
	let binary = "";
	for (let i = 0; i < bytes.length; i++) {
		binary += String.fromCharCode(bytes[i]);
	}
	return btoa(binary);
}

function base64ToBytes(b64) {
	const binary = atob(b64);
	const out = new Uint8Array(binary.length);
	for (let i = 0; i < binary.length; i++) {
		out[i] = binary.charCodeAt(i);
	}
	return out;
}

export class OutboundProxy extends WorkerEntrypoint {
	async fetch(request) {
		const headers = {};
		for (const [k, v] of request.headers.entries()) {
			headers[k] = v;
		}

		let bodyBase64 = null;
		if (request.method !== "GET" && request.method !== "HEAD" && request.body) {
			const buf = new Uint8Array(await request.arrayBuffer());
			if (buf.byteLength > 0) {
				bodyBase64 = bytesToBase64(buf);
			}
		}

		const props = this.ctx.props || {};
		const resp = await this.env.HOST_BRIDGE.fetch(
			"http://host-bridge/bridge/outbound",
			{
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-rivet-namespace": props.namespace ?? "",
					"x-rivet-pool": props.pool ?? "",
					"x-rivet-pool-token": props.poolToken ?? "",
				},
				body: JSON.stringify({
					url: request.url,
					method: request.method,
					headers,
					body_base64: bodyBase64,
				}),
			},
		);

		if (!resp.ok) {
			const detail = await resp.text();
			return new Response(`outbound blocked: ${detail}`, { status: resp.status });
		}

		const data = await resp.json();
		const bodyBytes = data.body_base64 ? base64ToBytes(data.body_base64) : null;
		return new Response(bodyBytes, {
			status: data.status,
			headers: data.headers || {},
		});
	}
}

export default {
	async fetch(request, env, ctx) {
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
				: [];

			const globalOutbound =
				ctx?.exports?.OutboundProxy
					? ctx.exports.OutboundProxy({
							props: { namespace, pool, poolToken },
						})
					: null;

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
				globalOutbound,
			};
		});

		const entrypoint = worker.getEntrypoint();
		return entrypoint.fetch(request);
	},
};
