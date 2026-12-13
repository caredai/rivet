// In-Isolate Actor Shim for @rivetkit/workerd-driver.
//
// Wraps unmodified RivetKit user actor definitions exported from
// `./__user_entry.mjs` and bridges SQLite (c.db), KV (c.kv), alarms
// (c.schedule), connections, broadcasts, and WebSockets back to
// rivet-workerd-host over `env.HOST_BRIDGE` using per-actor capability tokens.

import * as userModule from "./__user_entry.mjs";

const activeActors = new Map();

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
			const res = await call("/schedule/after", {
				delay_ms: Number(delayMs),
				action,
				args,
			});
			return res?.event_id;
		},
		async at(timestampMs, action, ...args) {
			const res = await call("/schedule/at", {
				timestamp_ms: Number(timestampMs),
				action,
				args,
			});
			return res?.event_id;
		},
		async cancel(eventId) {
			const res = await call("/schedule/cancel", { event_id: String(eventId) });
			return Boolean(res?.cancelled);
		},
		async clear() {
			await call("/alarm", { timestamp_ms: null });
		},
	};

	const queue = {
		async send(name, body) {
			const res = await call("/queue/send", { name, body });
			return res?.id;
		},
		async next(opts = {}) {
			const res = await call("/queue/next", {
				names: opts.names ?? null,
				timeout_ms: opts.timeoutMs ?? opts.timeout ?? null,
			});
			return res?.message ?? null;
		},
	};

	return {
		db,
		kv,
		schedule,
		queue,
		async sleep() {
			await call("/sleep", {});
		},
		async destroy() {
			await call("/destroy", {});
		},
		async broadcast(event, args) {
			await call("/broadcast", { event, args });
		},
		async connSend(connId, event, args) {
			await call(`/conn/${encodeURIComponent(connId)}/send`, { event, args });
		},
		async connDisconnect(connId, reason) {
			await call(`/conn/${encodeURIComponent(connId)}/disconnect`, {
				reason: reason ?? null,
			});
		},
		async wsSend(connId, kind, data) {
			await call(`/ws/${encodeURIComponent(connId)}/send`, { kind, data });
		},
		async wsClose(connId, code, reason) {
			await call(`/ws/${encodeURIComponent(connId)}/close`, {
				code: code ?? null,
				reason: reason ?? null,
			});
		},
	};
}

class BridgeWebSocket {
	constructor(connId, bridge) {
		this.connId = connId;
		this._bridge = bridge;
		this._listeners = { message: [], close: [] };
		this.readyState = 1; // OPEN
	}

	addEventListener(type, fn) {
		if (this._listeners[type]) {
			this._listeners[type].push(fn);
		}
	}

	removeEventListener(type, fn) {
		if (this._listeners[type]) {
			this._listeners[type] = this._listeners[type].filter((f) => f !== fn);
		}
	}

	send(data) {
		if (data instanceof Uint8Array || data instanceof ArrayBuffer) {
			const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
			return this._bridge.wsSend(this.connId, "binary", bytesToBase64(bytes));
		}
		return this._bridge.wsSend(this.connId, "text", String(data));
	}

	close(code, reason) {
		this.readyState = 3; // CLOSED
		return this._bridge.wsClose(this.connId, code, reason);
	}

	async _emitMessage(kind, data) {
		const decoded = kind === "binary" ? base64ToBytes(data) : data;
		const event = { data: decoded };
		for (const fn of this._listeners.message) {
			await fn(event);
		}
	}

	async _emitClose(code, reason, wasClean) {
		this.readyState = 3;
		const event = { code, reason, wasClean };
		for (const fn of this._listeners.close) {
			await fn(event);
		}
	}
}

function buildConnObject(record, connId, params = null) {
	return {
		id: connId,
		params,
		send(eventName, ...args) {
			return record.bridge.connSend(connId, eventName, args);
		},
		disconnect(reason) {
			return record.bridge.connDisconnect(connId, reason);
		},
	};
}

function buildActorContext(record, conn = null) {
	return {
		actorId: record.actorId,
		name: record.actorName,
		key: record.key,
		state: record.state,
		vars: record.vars,
		conn,
		conns: record.conns,
		db: record.bridge.db,
		kv: record.bridge.kv,
		schedule: record.bridge.schedule,
		queue: record.bridge.queue,
		sleep: () => record.bridge.sleep(),
		destroy: () => record.bridge.destroy(),
		broadcast(eventName, ...args) {
			return record.bridge.broadcast(eventName, args);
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
		hibernated = [],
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
		conns: new Map(),
		websockets: new Map(),
	};
	activeActors.set(actorId, record);

	for (const h of hibernated) {
		if (h && h.conn_id) {
			const conn = buildConnObject(record, h.conn_id, h.params ?? null);
			if (h.state !== undefined) {
				conn.state = h.state;
			}
			record.conns.set(h.conn_id, conn);
		}
	}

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
	const { actor_id: actorId, name, args = [], conn_id: connId = null } = body;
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

	const conn = connId ? record.conns.get(connId) ?? buildConnObject(record, connId) : null;
	const ctx = buildActorContext(record, conn);
	const result = await fn(ctx, ...(Array.isArray(args) ? args : [args]));
	record.state = ctx.state;

	return Response.json({ result: result ?? null });
}

async function handleConnPreflight(body) {
	const { actor_id: actorId, conn_id: connId, params = null } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ error: `actor "${actorId}" not active` }, { status: 404 });
	}
	if (typeof record.def.onBeforeConnect === "function") {
		const ctx = buildActorContext(record);
		await record.def.onBeforeConnect(ctx, params, { connId });
	}
	return Response.json({ ok: true });
}

async function handleConnOpen(body) {
	const { actor_id: actorId, conn_id: connId, params = null } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ error: `actor "${actorId}" not active` }, { status: 404 });
	}
	const conn = buildConnObject(record, connId, params);
	record.conns.set(connId, conn);
	if (typeof record.def.onConnect === "function") {
		const ctx = buildActorContext(record, conn);
		await record.def.onConnect(ctx, conn);
	}
	return Response.json({ ok: true });
}

async function handleConnClose(body) {
	const { actor_id: actorId, conn_id: connId } = body;
	const record = activeActors.get(actorId);
	if (!record) return Response.json({ ok: true });
	const conn = record.conns.get(connId) ?? buildConnObject(record, connId);
	record.conns.delete(connId);
	record.websockets.delete(connId);
	if (typeof record.def.onDisconnect === "function") {
		const ctx = buildActorContext(record, conn);
		await record.def.onDisconnect(ctx, conn);
	}
	return Response.json({ ok: true });
}

async function handleWsOpen(body) {
	const { actor_id: actorId, conn_id: connId } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ error: `actor "${actorId}" not active` }, { status: 404 });
	}
	const ws = new BridgeWebSocket(connId, record.bridge);
	record.websockets.set(connId, ws);
	if (typeof record.def.onWebSocket === "function") {
		const conn = record.conns.get(connId) ?? buildConnObject(record, connId);
		const ctx = buildActorContext(record, conn);
		await record.def.onWebSocket(ctx, ws);
	}
	return Response.json({ ok: true });
}

async function handleWsMessage(body) {
	const { actor_id: actorId, conn_id: connId, kind = "text", data = "" } = body;
	const record = activeActors.get(actorId);
	const ws = record?.websockets.get(connId);
	if (ws) {
		await ws._emitMessage(kind, data);
	}
	return Response.json({ ok: true });
}

async function handleWsClose(body) {
	const {
		actor_id: actorId,
		conn_id: connId,
		code = 1000,
		reason = "",
		was_clean: wasClean = true,
	} = body;
	const record = activeActors.get(actorId);
	const ws = record?.websockets.get(connId);
	if (ws) {
		record.websockets.delete(connId);
		await ws._emitClose(code, reason, wasClean);
	}
	return Response.json({ ok: true });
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
	if (reason === "destroy" && typeof record.def.onDestroy === "function") {
		await record.def.onDestroy(ctx);
	} else if (typeof record.def.onSleep === "function") {
		await record.def.onSleep(ctx);
	}

	return Response.json({ ok: true });
}

async function handleEvict(body) {
	const { actor_id: actorId } = body;
	activeActors.delete(actorId);
	return Response.json({ ok: true });
}

async function handleQueueSend(body) {
	const { actor_id: actorId, name, body: msgBody = null, conn_id: connId = null } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ error: `actor "${actorId}" not active` }, { status: 404 });
	}
	const handler = record.def.queues?.[name] ?? record.def.onQueue;
	if (typeof handler !== "function") {
		return Response.json({ handled: false, response: null });
	}
	const conn = connId ? record.conns.get(connId) ?? buildConnObject(record, connId) : null;
	const ctx = buildActorContext(record, conn);
	const response = await handler(ctx, { name, body: msgBody });
	return Response.json({ handled: true, response: response ?? null });
}

async function handleRunWake(body) {
	const { actor_id: actorId, wake_at: wakeAt, wake_revision: wakeRevision } = body;
	const record = activeActors.get(actorId);
	if (!record) {
		return Response.json({ ok: true });
	}
	if (typeof record.def.onRunWake === "function") {
		const ctx = buildActorContext(record);
		await record.def.onRunWake(ctx, { wakeAt, wakeRevision });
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
	const originalUri = request.headers.get("x-rivet-original-uri");
	let userRequest = request;
	if (originalUri) {
		const targetUrl = originalUri.startsWith("http://") || originalUri.startsWith("https://")
			? originalUri
			: `http://actor.internal${originalUri.startsWith("/") ? originalUri : `/${originalUri}`}`;
		const headers = new Headers(request.headers);
		for (const internalHeader of [
			"x-rivet-cache-key",
			"x-rivet-bundle-sha",
			"x-rivet-pool-token",
			"x-rivet-namespace",
			"x-rivet-pool",
			"x-rivet-actor-id",
			"x-rivet-original-uri",
		]) {
			headers.delete(internalHeader);
		}
		const init = { method: request.method, headers };
		if (request.method !== "GET" && request.method !== "HEAD") {
			init.body = request.body;
		}
		userRequest = new Request(targetUrl, init);
	}
	const ctx = buildActorContext(record);
	return record.def.onRequest(ctx, userRequest);
}

export default {
	async fetch(request, env) {
		const url = new URL(request.url);
		try {
			switch (url.pathname) {
				case "/internal/actor/start":
					return await handleStart(env, await request.json());
				case "/internal/actor/action":
					return await handleAction(await request.json());
				case "/internal/actor/conn-preflight":
					return await handleConnPreflight(await request.json());
				case "/internal/actor/conn-open":
					return await handleConnOpen(await request.json());
				case "/internal/actor/conn-close":
					return await handleConnClose(await request.json());
				case "/internal/actor/ws-open":
					return await handleWsOpen(await request.json());
				case "/internal/actor/ws-message":
					return await handleWsMessage(await request.json());
				case "/internal/actor/ws-close":
					return await handleWsClose(await request.json());
				case "/internal/actor/serialize-state":
					return await handleSerializeState(await request.json());
				case "/internal/actor/cleanup":
					return await handleCleanup(await request.json());
				case "/internal/actor/evict":
					return await handleEvict(await request.json());
				case "/internal/actor/queue-send":
					return await handleQueueSend(await request.json());
				case "/internal/actor/run-wake":
					return await handleRunWake(await request.json());
				case "/internal/actor/http":
					return await handleActorHttp(request);
				default:
					return new Response("not found", { status: 404 });
			}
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
