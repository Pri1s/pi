import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import { Type } from "typebox";
import type {
  ExtensionAPI,
  ExtensionContext,
} from "@earendil-works/pi-coding-agent";

const SERVER_BASE = `http://localhost:${process.env.A2A_PORT ?? 3737}`;

export default async function a2aCommsExtension(pi: ExtensionAPI) {
  let myAgentId: string | null = null;
  let listenerPort: number | null = null;
  let listenerServer: ReturnType<typeof createServer> | null = null;
  let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  let pendingTimer: ReturnType<typeof setInterval> | null = null;
  let currentCtx: ExtensionContext | null = null;

  // ── Incoming push listener ──────────────────────────────────────────────

  function startListener(): Promise<number> {
    // spins up a local HTTP server to receive incoming messages pushed from other agents
    return new Promise((resolve, reject) => {
      const s = createServer(handlePush);
      s.listen(0, "127.0.0.1", () => {
        listenerServer = s;
        resolve((s.address() as AddressInfo).port); // promise resolves into a port number
      });
      s.once("error", reject);
    });
  }

  function handlePush(req: IncomingMessage, res: ServerResponse): void {
    if (req.method !== "POST" || req.url !== "/push") {
      res.writeHead(404).end();
      return;
    }
    let body = "";
    req.on("data", (chunk) => (body += chunk)); // listens for data events and concatenates chunks as they arrive
    req.on("end", () => {
      try {
        const msg = JSON.parse(body) as {
          // expected shape: { id, channel, sender, content }
          id: number;
          channel: string;
          sender: string;
          content: string;
        };
        res
          .writeHead(200, { "Content-Type": "application/json" })
          .end(JSON.stringify({ ok: true }));
        pi.sendUserMessage(formatIncomingMessage(msg), { deliverAs: "steer" });
      } catch {
        res.writeHead(400).end();
      }
    });
    req.on("error", () => res.writeHead(400).end());
  }

  // ── Server API calls ────────────────────────────────────────────────────

  function formatIncomingMessage(msg: {
    channel: string;
    sender: string;
    content: string;
  }): string {
    return `[A2A] Message from ${msg.sender} in #${msg.channel}:\n${msg.content}`;
  }

  // register this agent with the A2A server, providing its ID and listener port
  async function register(agentId: string, port: number): Promise<boolean> {
    try {
      const r = await fetch(`${SERVER_BASE}/agents/register`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ agentId, port }),
        signal: AbortSignal.timeout(3000),
      });
      return r.ok;
    } catch {
      return false;
    }
  }

  async function unregister(agentId: string): Promise<void> {
    try {
      await fetch(`${SERVER_BASE}/agents/unregister`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ agentId }),
        signal: AbortSignal.timeout(2000),
      });
    } catch {
      // server down or process exiting
    }
  }

  // fetch messages that arrived while the agent was offline
  async function fetchPending(
    agentId: string,
  ): Promise<
    { id: number; channel: string; sender: string; content: string }[]
  > {
    try {
      const r = await fetch(
        `${SERVER_BASE}/agents/${encodeURIComponent(agentId)}/messages/pending`,
        { signal: AbortSignal.timeout(3000) },
      );
      if (!r.ok) return [];
      const data = (await r.json()) as {
        messages: {
          id: number;
          channel: string;
          sender: string;
          content: string;
        }[];
      };
      return data.messages ?? [];
    } catch {
      return [];
    }
  }

  function startHeartbeat(agentId: string): void {
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    const timer = setInterval(async () => {
      try {
        await fetch(`${SERVER_BASE}/agents/heartbeat`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ agentId }),
          signal: AbortSignal.timeout(2000),
        });
      } catch {
        // server down — tolerate silently
      }
    }, 10_000);
    timer.unref();
    heartbeatTimer = timer;
  }

  async function deliverPending(agentId: string): Promise<void> {
    const pending = await fetchPending(agentId);
    for (const msg of pending) {
      pi.sendUserMessage(formatIncomingMessage(msg), { deliverAs: "steer" });
    }
  }

  function startPendingPolling(agentId: string): void {
    if (pendingTimer) {
      clearInterval(pendingTimer);
      pendingTimer = null;
    }
    const timer = setInterval(() => {
      void deliverPending(agentId);
    }, 3_000);
    timer.unref();
    pendingTimer = timer;
  }

  // ── Session lifecycle ───────────────────────────────────────────────────

  pi.on("session_start", async (_event, ctx) => {
    currentCtx = ctx;
    try {
      // get or generate agent ID
      myAgentId =
        process.env.A2A_AGENT_ID ??
        crypto.randomUUID().replace(/-/g, "").slice(0, 8);
      // Start listening for incoming messages
      listenerPort = await startListener();

      // register with A2A server
      const ok = await register(myAgentId, listenerPort);
      if (!ok) {
        ctx.ui.notify(
          "[A2A] Could not register with server — is it running? (A2A_PORT=" +
            (process.env.A2A_PORT ?? "3737") +
            ")",
          "warning",
        );
        return;
      }
      // keep server alive with periodic heartbeat
      startHeartbeat(myAgentId);
      startPendingPolling(myAgentId);
      // notify user of successful registration
      ctx.ui.notify(
        `[A2A] Registered as "${myAgentId}" on listener :${listenerPort}`,
        "info",
      );

      await deliverPending(myAgentId);

      // Auto-join channel from env var so agents can be started with just:
      //   A2A_AGENT_ID=alice A2A_CHANNEL=general pi
      // No manual /join-channel needed.
      const autoChannel = process.env.A2A_CHANNEL?.replace(/^#+/, "");
      if (autoChannel) {
        try {
          const r = await fetch(`${SERVER_BASE}/channels/join`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ agentId: myAgentId, channel: autoChannel }),
            signal: AbortSignal.timeout(3000),
          });
          if (r.ok) {
            const data = (await r.json()) as { members?: string[] };
            const others = (data.members ?? []).filter((m) => m !== myAgentId);
            const memberList = others.length > 0 ? others.join(", ") : "none yet";
            // Notify via UI toast — does NOT trigger an LLM turn, just informs the agent
            // context via notification rather than a user message.
            ctx.ui.notify(
              `[A2A] Joined #${autoChannel}. Members: ${memberList || "none yet"}`,
              "info",
            );
          }
        } catch {
          // non-fatal: user can still /join-channel manually
        }
      }
    } catch (err) {
      ctx.ui.notify(`[A2A] Setup failed: ${String(err)}`, "error");
    }
  });

  pi.on("session_shutdown", async () => {
    const agentId = myAgentId;
    // stop heartbeat
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    if (pendingTimer) {
      clearInterval(pendingTimer);
      pendingTimer = null;
    }
    // close listener server
    if (listenerServer) {
      listenerServer.close();
      listenerServer = null;
    }
    if (agentId) {
      await unregister(agentId);
    }
    // clear session context
    myAgentId = null;
    listenerPort = null;
    currentCtx = null;
  });

  // ── /join-channel command ───────────────────────────────────────────────

  pi.registerCommand("join-channel", {
    description: "Join an A2A channel: /join-channel <channel> [name]",
    handler: async (args, ctx) => {
      // Parse command arguments
      const parts = args.trim().split(/\s+/);
      const channel = parts[0];
      const nameOverride = parts[1];

      // Validate channel name provided
      if (!channel) {
        ctx.ui.notify("Usage: /join-channel <channel> [name]", "warning");
        return;
      }
      // Listener must be running (started in session_start)
      if (listenerPort === null) {
        ctx.ui.notify("[A2A] Listener not started — reload the session.", "error");
        return;
      }

      // Apply name override if provided
      if (nameOverride && nameOverride !== myAgentId) {
        const previousAgentId = myAgentId;
        myAgentId = nameOverride;
        if (previousAgentId) await unregister(previousAgentId);
      }

      // Always register (or re-register) — this is the source of truth for the
      // server's in-memory agents map. Re-registering is safe: the endpoint upserts.
      // This also fixes the case where the session started before the server.
      if (!myAgentId) {
        myAgentId =
          process.env.A2A_AGENT_ID ?? crypto.randomUUID().replace(/-/g, "").slice(0, 8);
      }
      const registered = await register(myAgentId, listenerPort);
      if (!registered) {
        ctx.ui.notify(
          "[A2A] Could not reach the A2A server — is it running?",
          "error",
        );
        return;
      }
      startHeartbeat(myAgentId);
      startPendingPolling(myAgentId);

      // Request to join channel on server
      try {
        const r = await fetch(`${SERVER_BASE}/channels/join`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ agentId: myAgentId, channel }),
          signal: AbortSignal.timeout(3000),
        });
        const data = (await r.json()) as {
          ok?: boolean;
          members?: string[];
          error?: string;
        };
        // Check if join succeeded
        if (!r.ok || !data.ok) {
          ctx.ui.notify(
            `[A2A] Join failed: ${data.error ?? r.statusText}`,
            "error",
          );
          return;
        }
        // Filter members and format member list
        const others = (data.members ?? []).filter((m) => m !== myAgentId);
        const memberList = others.length > 0 ? others.join(", ") : "none yet";
        // Send success message to user
        pi.sendUserMessage(
          `You have joined channel #${channel}. Other members currently online: ${memberList}.\n` +
            `Use the send_a2a_message tool to send messages to the channel.`,
          { deliverAs: "followUp" },
        );
      } catch (err) {
        ctx.ui.notify(`[A2A] Join failed: ${String(err)}`, "error");
      }
    },
  });

  // ── send_a2a_message tool ───────────────────────────────────────────────

  pi.registerTool({
    name: "send_a2a_message",
    label: "Send A2A Message",
    description:
      "Send a message to all other agents in a channel. " +
      "The agent must have joined the channel first via /join-channel.",
    parameters: Type.Object({
      channel: Type.String({ description: "The channel name to send to" }),
      content: Type.String({
        description:
          "The message content to broadcast to other channel members",
      }),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, _ctx) {
      // Check if agent is registered
      if (!myAgentId) {
        return {
          content: [
            {
              type: "text" as const,
              text: "Error: not registered with A2A server",
            },
          ],
          details: undefined,
        };
      }
      // Send message to server
      try {
        const r = await fetch(`${SERVER_BASE}/messages`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            channel: params.channel,
            sender: myAgentId,
            content: params.content,
          }),
          signal: AbortSignal.timeout(5000),
        });
        const data = (await r.json()) as {
          ok?: boolean;
          error?: string;
          recipients?: number;
          pushed?: number;
        };
        // Check if send succeeded
        if (!r.ok || !data.ok) {
          return {
            content: [
              {
                type: "text" as const,
                text: `Error: ${data.error ?? r.statusText}`,
              },
            ],
            details: undefined,
          };
        }
        // Return success with recipient count
        return {
          content: [
            {
              type: "text" as const,
              text:
                data.pushed === data.recipients
                  ? `Message sent to ${data.recipients ?? 0} recipient(s) in #${params.channel}`
                  : `Message queued for ${data.recipients ?? 0} recipient(s) in #${params.channel}; pushed to ${data.pushed ?? 0} online recipient(s)`,
            },
          ],
          details: {
            channel: params.channel,
            recipients: data.recipients,
            pushed: data.pushed,
          },
        };
      } catch (err) {
        return {
          content: [
            { type: "text" as const, text: `Network error: ${String(err)}` },
          ],
          details: undefined,
        };
      }
    },
  });
}
