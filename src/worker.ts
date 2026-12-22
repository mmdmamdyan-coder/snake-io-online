import { DurableObject } from "cloudflare:workers";

interface Env {
  GAME_ROOM: DurableObjectNamespace<GameRoom>;
  ASSETS: Fetcher;
}

type PlayerSnapshot = {
  clientId: string;
  name: string;
  x: number;
  y: number;
  angle: number;
  score: number;
  boosting: boolean;
  skin: { colors: string[]; headColor: string; accentColor: string };
  eyeStyle: string;
  accessory: string;
  trail: string;
  history: { x: number; y: number }[];
};

type SocketState = {
  playerId: string;
  clientId: string;
  name: string;
  snapshot: PlayerSnapshot | null;
  lastUpdate: number;
};

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("WebSocket upgrade required", { status: 426 });
      }
      const room = (url.searchParams.get("room") || "public").slice(0, 32);
      const stub = env.GAME_ROOM.getByName(room);
      return stub.fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};

export class GameRoom extends DurableObject<Env> {
  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }

    const url = new URL(request.url);
    const name = (url.searchParams.get("name") || "بازیکن").replace(/[<>]/g, "").slice(0, 18);
    const clientId = (url.searchParams.get("clientId") || "").slice(0, 64);
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    const playerId = crypto.randomUUID();
    const state: SocketState = { playerId, clientId, name, snapshot: null, lastUpdate: 0 };

    // A browser has one live game session per room. Close an older tab/session
    // using the same persistent client ID before registering the new socket.
    if (clientId) {
      for (const socket of this.ctx.getWebSockets()) {
        const current = socket.deserializeAttachment() as SocketState | null;
        if (current?.clientId === clientId) {
          try { socket.close(4001, "Replaced by a newer session"); } catch {}
        }
      }
    }

    const players = this.ctx.getWebSockets().map((socket) => {
      const current = socket.deserializeAttachment() as SocketState | null;
      return current?.snapshot && current.clientId !== clientId
        ? { playerId: current.playerId, snapshot: current.snapshot }
        : null;
    }).filter(Boolean);

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment(state);
    server.send(JSON.stringify({ type: "roster", players }));
    // Ask already-connected clients to immediately publish a fresh snapshot for the newcomer.
    this.broadcast({ type: "request_state" }, server);
    this.broadcast({ type: "joined", playerId, name }, server);

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    if (typeof message !== "string" || message.length > 50000) return;
    let data: any;
    try { data = JSON.parse(message); } catch { return; }
    if (data?.type !== "state" || !data.player || typeof data.player !== "object") return;

    const state = ws.deserializeAttachment() as SocketState | null;
    if (!state) return;
    const now = Date.now();
    if (now - state.lastUpdate < 18) return;

    const p = data.player;
    const num = (v: unknown, min: number, max: number) =>
      typeof v === "number" && Number.isFinite(v) ? Math.max(min, Math.min(max, v)) : 0;
    const color = (v: unknown, fallback: string) =>
      typeof v === "string" && /^#[0-9a-fA-F]{6}$/.test(v) ? v : fallback;
    const colors = Array.isArray(p.skin?.colors)
      ? p.skin.colors.slice(0, 6).map((c: unknown) => color(c, "#10b981"))
      : ["#10b981", "#059669"];
    const history = Array.isArray(p.history) ? p.history.slice(0, 180).map((point: any) => ({
      x: num(point?.x, -6000, 6000),
      y: num(point?.y, -6000, 6000),
    })) : [];
    const snapshot: PlayerSnapshot = {
      clientId: state.clientId,
      name: state.name,
      x: num(p.x, -6000, 6000),
      y: num(p.y, -6000, 6000),
      angle: num(p.angle, -Math.PI * 4, Math.PI * 4),
      score: num(p.score, 10, 50000),
      boosting: Boolean(p.boosting),
      skin: {
        colors,
        headColor: color(p.skin?.headColor, colors[0] || "#10b981"),
        accentColor: color(p.skin?.accentColor, "#fde047"),
      },
      eyeStyle: typeof p.eyeStyle === "string" ? p.eyeStyle.slice(0, 24) : "classic",
      accessory: typeof p.accessory === "string" ? p.accessory.slice(0, 24) : "none",
      trail: typeof p.trail === "string" ? p.trail.slice(0, 24) : "none",
      history,
    };

    ws.serializeAttachment({ ...state, snapshot, lastUpdate: now });
    this.broadcast({ type: "state", playerId: state.playerId, player: snapshot }, ws);
  }

  async webSocketClose(ws: WebSocket): Promise<void> {
    const state = ws.deserializeAttachment() as SocketState | null;
    if (!state) return;
    // Do not announce a client as gone if its replacement socket is already active.
    const replacementActive = state.clientId && this.ctx.getWebSockets().some((socket) => {
      if (socket === ws || socket.readyState !== WebSocket.OPEN) return false;
      const other = socket.deserializeAttachment() as SocketState | null;
      return other?.clientId === state.clientId;
    });
    if (!replacementActive) {
      this.broadcast({ type: "left", playerId: state.playerId, clientId: state.clientId });
    }
  }

  async webSocketError(ws: WebSocket): Promise<void> {
    const state = ws.deserializeAttachment() as SocketState | null;
    if (state) {
      const replacementActive = state.clientId && this.ctx.getWebSockets().some((socket) => {
        if (socket === ws || socket.readyState !== WebSocket.OPEN) return false;
        const other = socket.deserializeAttachment() as SocketState | null;
        return other?.clientId === state.clientId;
      });
      if (!replacementActive) {
        this.broadcast({ type: "left", playerId: state.playerId, clientId: state.clientId });
      }
    }
    try { ws.close(1011, "Connection error"); } catch {}
  }

  private broadcast(data: unknown, except?: WebSocket): void {
    const payload = JSON.stringify(data);
    for (const socket of this.ctx.getWebSockets()) {
      if (socket !== except && socket.readyState === WebSocket.OPEN) {
        try { socket.send(payload); } catch {}
      }
    }
  }
}
