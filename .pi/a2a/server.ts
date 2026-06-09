import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import { join, dirname } from "node:path";
import { openDb, type Db } from "./comms.ts";

const PORT = Number(process.env.A2A_PORT ?? 3737);
const DB_PATH =
	process.env.A2A_DB ?? join(dirname(fileURLToPath(import.meta.url)), "a2a.db");

interface AgentRegistration {
	agentId: string;
	listenerPort: number;
	lastSeen: number;
}

const agents = new Map<string, AgentRegistration>();
const startTime = Date.now();
let db: Db;

// ── Helpers ──────────────────────────────────────────────────────────────────

function readBody(req: IncomingMessage): Promise<string> {
	return new Promise((resolve, reject) => {
		let data = "";
		req.on("data", (chunk) => (data += chunk));
		req.on("end", () => resolve(data));
		req.on("error", reject);
	});
}

function json(res: ServerResponse, status: number, body: unknown): void {
	const payload = JSON.stringify(body);
	res.writeHead(status, { "Content-Type": "application/json" });
	res.end(payload);
}

function formatChannels(channels: string[]): string {
	return channels.length > 0 ? channels.map((channel) => `#${channel}`).join(", ") : "none";
}

async function parseJson(req: IncomingMessage): Promise<unknown> {
	const raw = await readBody(req);
	return JSON.parse(raw);
}

/** Normalize channel names — strip any leading # so "general" and "#general" are the same. */
function normChannel(name: string): string {
	return name.replace(/^#+/, "").trim();
}

// ── Push a message to an online agent ────────────────────────────────────────

async function pushToAgent(
	reg: AgentRegistration,
	msgId: number,
	channel: string,
	sender: string,
	content: string,
): Promise<void> {
	const res = await fetch(`http://localhost:${reg.listenerPort}/push`, {
		method: "POST",
		headers: { "Content-Type": "application/json" },
		body: JSON.stringify({ id: msgId, channel, sender, content }),
		signal: AbortSignal.timeout(2000),
	});
	if (!res.ok) throw new Error(`Agent returned ${res.status}`);
}

// ── Route handlers ────────────────────────────────────────────────────────────

async function handleRegister(req: IncomingMessage, res: ServerResponse): Promise<void> {
	const body = (await parseJson(req)) as { agentId?: string; port?: number };
	if (!body.agentId || !body.port) {
		json(res, 400, { error: "agentId and port are required" });
		return;
	}
	agents.set(body.agentId, {
		agentId: body.agentId,
		listenerPort: body.port,
		lastSeen: Date.now(),
	});
	console.log(`[register] ${body.agentId} on listener :${body.port}`);
	json(res, 200, { ok: true, agentId: body.agentId });
}

async function handleHeartbeat(req: IncomingMessage, res: ServerResponse): Promise<void> {
	const body = (await parseJson(req)) as { agentId?: string };
	if (!body.agentId) {
		json(res, 400, { error: "agentId is required" });
		return;
	}
	const reg = agents.get(body.agentId);
	if (reg) reg.lastSeen = Date.now();
	json(res, 200, { ok: true });
}

async function handleUnregister(req: IncomingMessage, res: ServerResponse): Promise<void> {
	const body = (await parseJson(req)) as { agentId?: string };
	if (!body.agentId) {
		json(res, 400, { error: "agentId is required" });
		return;
	}
	const registered = agents.delete(body.agentId);
	const channels = db.removeAgentFromChannels(body.agentId);
	console.log(
		`[unregister] ${body.agentId} (registered: ${registered ? "yes" : "no"}, channels: ${formatChannels(channels)})`,
	);
	json(res, 200, { ok: true, agentId: body.agentId, registered, channels });
}

async function handleJoin(req: IncomingMessage, res: ServerResponse): Promise<void> {
	const body = (await parseJson(req)) as { agentId?: string; channel?: string };
	if (!body.agentId || !body.channel) {
		json(res, 400, { error: "agentId and channel are required" });
		return;
	}
	const channel = normChannel(body.channel);
	const members = db.joinChannel(channel, body.agentId);
	console.log(`[join] ${body.agentId} → #${channel} (members: ${members.join(", ")})`);
	json(res, 200, { ok: true, channel, members });
}

async function handleSendMessage(req: IncomingMessage, res: ServerResponse): Promise<void> {
	const body = (await parseJson(req)) as {
		channel?: string;
		sender?: string;
		content?: string;
	};
	if (!body.channel || !body.sender || !body.content) {
		json(res, 400, { error: "channel, sender, and content are required" });
		return;
	}

	const channel = normChannel(body.channel);

	if (!db.isAgentInChannel(channel, body.sender)) {
		json(res, 403, { error: `${body.sender} is not a member of #${channel}` });
		return;
	}

	const recipients = db.getChannelMembers(channel).filter((m) => m !== body.sender);
	let pushed = 0;

	const preview = body.content!.length > 60
		? body.content!.slice(0, 60) + "…"
		: body.content!;
	console.log(`[send] ${body.sender} → #${channel}: "${preview}"`);

	for (const recipient of recipients) {
		const msgId = db.writeMessage(channel, body.sender!, recipient, body.content!);
		const reg = agents.get(recipient);
		if (!reg) {
			console.log(`  → ${recipient}: offline (queued as msg #${msgId})`);
			continue;
		}
		pushToAgent(reg, msgId, body.channel, body.sender!, body.content!)
			.then(() => {
				db.markDelivered(msgId);
				console.log(`  → ${recipient} :${reg.listenerPort} ✓`);
			})
			.catch((err: unknown) => {
				const reason = err instanceof Error ? err.message : String(err);
				console.log(`  → ${recipient} :${reg.listenerPort} ✗ (${reason}, queued as msg #${msgId})`);
			});
		pushed++;
	}

	if (recipients.length === 0) {
		console.log(`  (no other members in #${body.channel})`);
	}

	json(res, 200, { ok: true, recipients: recipients.length, pushed });
}

async function handlePending(
	req: IncomingMessage,
	res: ServerResponse,
	agentId: string,
): Promise<void> {
	const messages = db.getPendingMessages(agentId);
	const ids = messages.map((m) => m.id);
	db.markManyDelivered(ids);
	json(res, 200, { messages });
}

function handleHealth(_req: IncomingMessage, res: ServerResponse): void {
	json(res, 200, {
		ok: true,
		agents: agents.size,
		uptimeMs: Date.now() - startTime,
	});
}

function handleEvents(_req: IncomingMessage, res: ServerResponse): void {
	res.writeHead(200, {
		"Content-Type": "text/event-stream",
		"Cache-Control": "no-cache",
		Connection: "keep-alive",
	});
	res.write(": connected\n\n");
	// Stub: close after 30s to avoid hanging connections
	const timer = setTimeout(() => res.end(), 30_000);
	res.on("close", () => clearTimeout(timer));
}

// ── Main router ───────────────────────────────────────────────────────────────

const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
	const url = req.url ?? "/";
	const method = req.method ?? "GET";

	try {
		if (method === "POST" && url === "/agents/register") return await handleRegister(req, res);
		if (method === "POST" && url === "/agents/heartbeat") return await handleHeartbeat(req, res);
		if (method === "POST" && url === "/agents/unregister") return await handleUnregister(req, res);
		if (method === "POST" && url === "/channels/join") return await handleJoin(req, res);
		if (method === "POST" && url === "/messages") return await handleSendMessage(req, res);
		if (method === "GET" && url === "/health") return handleHealth(req, res);
		if (method === "GET" && url === "/events") return handleEvents(req, res);

		const pendingMatch = url.match(/^\/agents\/([^/]+)\/messages\/pending$/);
		if (method === "GET" && pendingMatch?.[1]) {
			return await handlePending(req, res, decodeURIComponent(pendingMatch[1]));
		}

		json(res, 404, { error: "Not found" });
	} catch (err) {
		console.error("[error]", err);
		json(res, 500, { error: String(err) });
	}
});

// ── Stale agent eviction ──────────────────────────────────────────────────────

const evictionInterval = setInterval(() => {
	const cutoff = Date.now() - 35_000;
	for (const [id, reg] of agents) {
		if (reg.lastSeen < cutoff) {
			agents.delete(id);
			const channels = db.removeAgentFromChannels(id);
			console.log(`[evict] ${id} (heartbeat timeout, channels: ${formatChannels(channels)})`);
		}
	}
}, 30_000);
evictionInterval.unref();

// ── Start ─────────────────────────────────────────────────────────────────────

db = openDb(DB_PATH);
db.pruneDelivered();

server.listen(PORT, "127.0.0.1", () => {
	console.log(`A2A server listening on :${PORT}  db=${DB_PATH}`);
});

process.on("SIGTERM", () => {
	server.close(() => {
		db.close();
		process.exit(0);
	});
});
