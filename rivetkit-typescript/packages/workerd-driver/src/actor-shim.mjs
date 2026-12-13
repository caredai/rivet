// In-Isolate Actor Shim for @rivetkit/workerd-driver.
//
// Wraps unmodified RivetKit user actor definitions exported from
// `./__user_entry.mjs` and bridges SQLite (c.db), KV (c.kv), alarms
// (c.schedule), and lifecycle events back to rivet-workerd-host over
// `env.HOST_BRIDGE` using per-actor capability tokens.

import * as userModule from "./__user_entry.mjs";

const activeActors = new Map();

function resolveActorDefinitions() {
	if (userModule.registry?.config?.use) {
		return userModule.registry.config.use;
	}
	if (userModule.default?.config?.use) {
		return userModule.default.config.use;
	}
	if (userModule.actors && typeof userModule.actors === "object") {
		return userModule.actors;
	}
	if (userModule.default && typeof userModule.default === "object") {
		return userModule.default;
	}
	return {};
}

function getActorDefinition(actorName) {
	const defs = resolveActorDefinitions();
	const def = defs[actorName];
	if (!def) {
		throw new Error(`actor "${actorName}" not found in bundle`);
	}
	return def.config ? def.config : def;
}

function createBridgeClient(env, actorId, capabilityToken) {
	const call = async (path, payload) => {
		const resp = await env.HOST_BRIDGE.fetch(
			`http://host-bridge/bridge/actor/${encodeURIComponent(actorId)}${path}`,
			{
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-rivet-capability-token": capabilityToken,
				},
				body: JSON.stringify(payload ?? {}),
			},
		);
		if (!resp.ok) {
			const text = await resp.text();
			throw new Error(`HOST_BRIDGE ${path} failed (${resp.status}): ${text}`);
		}
		if (resp.status === 204) return undefined;
		return resp.json();
	};

	const db = {
		async execute(sql, params = []) {
			return call("/sql/execute", { sql, params });
		},
		async query(sql, params = []) {
			return call("/sql/query", { sql, params });
		},
		async batch(statements) {
			return call("/sql/batch", { statements });
		},
	};

	const kv = {
		async get(key) {
			const res = await call("/kv/get", { key });
			return res.value ?? null;
		},
		async put(key, value) {
			await call("/kv/put", { key, value });
		},
		async delete(key) {
			await call("/kv/delete", { key });
		},
		async list(prefix = "") {
			const res = await call("/kv/list", { prefix });
			return res.entries ?? [];
		},
	};

	const schedule = {
		async after(delayMs, action, ...args) {
			const timestampMs = Date.now() + Number(delayMs);
			await call("/alarm", { timestamp_ms: timestampMs, action, args });
		},
		async at(timestampMs, action, ...args) {
			await call("/alarm", { timestamp_ms: Number(timestampMs), action, args });
		},
		async clear() {
			await call("/alarm", { timestamp_ms: null });
		},
	};

	return {
		db,
		kv,
		schedule,
		async sleep() {
			await call("/sleep", {});
		},
		async destroy() {
			await call("/destroy", {});
		},
	};
}

function buildActorContext(record) {
	return {
		actorId: record.actorId,
		name: record.actorName,
		key: record.key,
		state: record.state,
		vars: record.vars,
		db: record.bridge.db,
		kv: record.bridge.kv,
		schedule: record.bridge.schedule,
		sleep: () => record.bridge.sleep(),
		destroy: () => record.bridge.destroy(),
		broadcast(eventName, ...args) {
			// Phase 0: tracked for connection fan-out in Phase 1.
			record.lastBroadcast = { eventName, args };
		},
	};
}

async function handleStart(env, body) {
	const {
		actor_id: actorId,
		actor_name: actorName,
		key = [],
		is_new: isNew = false,
		snapshot = null,
		input = null,
		capability_token: capabilityToken,
	} = body;

	const def = getActorDefinition(actorName);
	const bridge = createBridgeClient(env, actorId, capabilityToken);

	let state;
	if (snapshot !== null && snapshot !== undefined) {
		state = snapshot;
	} else if (typeof def.createState === "function") {
		state = await def.createState({ actorId, name: actorName, key }, input);
	} else if (def.state !== undefined) {
		state = structuredClone(def.state);
	} else {
		state = {};
	}

	const vars =
		typeof def.createVars === "function"
			? await def.createVars({ actorId, name: actorName, key })
			: def.vars
				? structuredClone(def.vars)
				: {};

	const record = {
		actorId,
		actorName,
		key,
		def,
		state,
		vars,
		bridge,
		capabilityToken,
	};
	activeActors.set(actorId, record);

	const ctx = buildActorContext(record);
	if (isNew && typeof def.onCreate === "function") {
		await def.onCreate(ctx, input);
	}
	if (typeof def.onWake === "function") {
		await def.onWake(ctx);
	}

	return Response.json({ ok: true });
}

async function handleAction(body) {
	const { actor_id: actorId, name, args = [] } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json(
			{ error: `actor "${actorId}" is not active in isolate` },
			{ status: 404 },
		);
	}

	const actions = record.def.actions || {};
	const fn = actions[name];
	if (typeof fn !== "function") {
		return Response.json(
			{ error: `action "${name}" not found on actor "${record.actorName}"` },
			{ status: 404 },
		);
	}

	const ctx = buildActorContext(record);
	const result = await fn(ctx, ...(Array.isArray(args) ? args : [args]));
	record.state = ctx.state;

	return Response.json({ result: result ?? null });
}

async function handleSerializeState(body) {
	const { actor_id: actorId } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ state: null });
	}
	return Response.json({ state: record.state });
}

async function handleCleanup(body) {
	const { actor_id: actorId, reason = "sleep" } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ ok: true });
	}

	const ctx = buildActorContext(record);
	try {
		if (reason === "destroy" && typeof record.def.onDestroy === "function") {
			await record.def.onDestroy(ctx);
		} else if (typeof record.def.onSleep === "function") {
			await record.def.onSleep(ctx);
		}
	} finally {
		activeActors.delete(actorId);
	}

	return Response.json({ ok: true });
}

async function handleActorHttp(request) {
	const actorId = request.headers.get("x-rivet-actor-id");
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json(
			{ error: `actor "${actorId}" is not active in isolate` },
			{ status: 404 },
		);
	}
	if (typeof record.def.onRequest !== "function") {
		return new Response("actor does not implement onRequest", { status: 404 });
	}
	const ctx = buildActorContext(record);
	return record.def.onRequest(ctx, request);
}

export default {
	async fetch(request, env) {
		const url = new URL(request.url);
		try {
			if (url.pathname === "/internal/actor/start") {
				return await handleStart(env, await request.json());
			}
			if (url.pathname === "/internal/actor/action") {
				return await handleAction(await request.json());
			}
			if (url.pathname === "/internal/actor/serialize-state") {
				return await handleSerializeState(await request.json());
			}
			if (url.pathname === "/internal/actor/cleanup") {
				return await handleCleanup(await request.json());
			}
			if (url.pathname === "/internal/actor/http") {
				return await handleActorHttp(request);
			}
			return new Response("not found", { status: 404 });
		} catch (err) {
			return Response.json(
				{
					error: err instanceof Error ? err.message : String(err),
					stack: err instanceof Error ? err.stack : undefined,
				},
				{ status: 500 },
			);
		}
	},
};
