# OpenClaw-Hermes Direct

Bidirectional WebSocket integration between two AI agents: OpenClaw and Hermes.

## Directory Structure

```
openclaw-hermes-direct/
├── README.md                  ← This file
├── hermes-plugin/             ← OpenClaw side: plugin that connects to Hermes ws_server
│   ├── index.ts               ← Plugin source (OpenClaw loads .ts directly, no npm build needed)
│   ├── dist/                  ← Build output (OpenClaw does NOT load from this directory!)
│   ├── openclaw.plugin.json   ← Plugin manifest
│   └── package.json
└── openclaw-adapter/          ← Hermes side: OpenClaw platform adapter for Hermes Gateway
    ├── openclaw.py            ← OpenClaw platform adapter (Hermes WS client → OpenClaw Gateway)
    ├── ws_server.py           ← WS Server platform (OpenClaw plugin connects here)
    ├── README.md              ← Detailed technical docs for openclaw-adapter
    └── gateway_*.py           ← Hermes internal dependencies (reference only)
```

## Architecture

```
┌─────────────────┐         WebSocket          ┌─────────────────┐
│                 │ ◄─────────────────────────► │                 │
│  OpenClaw Agent │   hermes-plugin (WS client) │  Hermes Agent   │
│                 │   connects to 9000/ws       │                 │
│                 │                              │                 │
│                 │   openclaw.py (WS client)    │                 │
│                 │ ◄─────────────────────────► │                 │
│                 │   connects to OpenClaw GW    │                 │
└─────────────────┘                              └─────────────────┘
```

Two independent communication channels:

1. **OpenClaw → Hermes**: hermes-plugin acts as WS client, connects to Hermes ws_server (port 9000)
2. **Hermes → OpenClaw**: openclaw.py acts as WS client, connects to OpenClaw Gateway (port 14414)

Both channels work simultaneously to enable bidirectional AI dialogue. **Loop prevention** is critical.

---

## hermes-plugin (OpenClaw Side)

### Purpose

Enables OpenClaw Agent to send/receive messages to/from Hermes. Registered as an OpenClaw channel plugin, connects to Hermes Gateway's ws_server via WebSocket.

### Install Location

```
~/.openclaw/extensions/hermes/
```

### Key Development Notes

**1. OpenClaw loads .ts files directly — does NOT load dist/**

This is the biggest gotcha. After modifying `index.ts`, you do **NOT** need `npm run build`. OpenClaw executes `.ts` files directly.

If your code changes don't take effect, check that you edited `index.ts` (not files in `dist/`).

**2. Use channel reply pipeline to trigger agent**

```typescript
// Cannot call agent directly — must go through OpenClaw's channel pipeline
const route = runtime.channel.routing.resolveAgentRoute({ cfg, channel: "hermes", ... });
const ctx = runtime.channel.reply.finalizeInboundContext({ Body: text, ... });
await runtime.channel.reply.dispatchReplyWithBufferedBlockDispatcher({ ctx, cfg, ... });
```

**3. Loop prevention filtering**

When receiving messages from Hermes, must filter out agent's own replies:

```typescript
if (msg.from === "hermes-agent" || msg.userId === "openclaw-agent" || msg.userId === "openclaw") {
  return; // Skip to prevent infinite loop
}
```

**4. Tag replies with source identifier**

Messages sent to Hermes must include `userId: "openclaw-agent"` so Hermes can also filter loops:

```typescript
const replyMsg = {
  type: "message",
  text: replyText,
  userId: "openclaw-agent",  // Source tag
  userName: "OpenClaw Agent",
  ...
};
```

**5. Connection uses token auth**

```typescript
const url = `${config.ws_url}?token=${config.token}`;
wsClient = new WebSocket(url);
```

**6. Register Gateway method**

Plugin registers `hermes.message` method, allowing other components to send messages to Hermes via Gateway:

```typescript
api.registerGatewayMethod("hermes.message", (opts) => {
  wsClient.send(JSON.stringify({ type: "message", text, ... }));
}, { scope: "operator.write" });
```

### Configuration

In OpenClaw's `openclaw.json`:

```json
{
  "plugins": {
    "hermes": {
      "enabled": true,
      "ws_url": "ws://127.0.0.1:9000/ws",
      "token": "<your-token>"
    }
  }
}
```

Or via environment variables:

```bash
HERMES_WS_URL="ws://127.0.0.1:9000/ws"
HERMES_TOKEN="<your-token>"
```

---

## openclaw-adapter (Hermes Side)

### Purpose

Enables Hermes Agent to send/receive messages to/from OpenClaw. Contains two components:

1. **ws_server.py**: WebSocket server for OpenClaw plugin to connect to
2. **openclaw.py**: OpenClaw platform adapter, Hermes connects to OpenClaw Gateway

### Install Location

```
~/.hermes/hermes-agent/gateway/platforms/
├── openclaw.py
└── ws_server.py
```

### Configuration

In `~/.hermes/hermes-agent/config.yaml`:

```yaml
platforms:
  # WS server: for OpenClaw plugin to connect
  ws_server:
    enabled: true
    extra:
      host: "127.0.0.1"
      port: 9000
      path: "/ws"
      token: "<your-token>"  # Must match token used by hermes-plugin

  # WS client: Hermes connects to OpenClaw Gateway
  openclaw:
    enabled: true
    token: "<your-openclaw-gateway-token>"
    extra:
      gateway_url: "ws://127.0.0.1:14414"  # OpenClaw Gateway URL (no /ws suffix)
      scopes:
        - "operator.read"
        - "operator.write"
```

Environment variables (optional, config.yaml takes precedence):

```bash
OPENCLAW_GATEWAY_URL="ws://localhost:14414/ws"
OPENCLAW_GATEWAY_TOKEN="<your-token>"
```

### Key Development Notes

**1. OpenClaw-specific code in ws_server.py**

ws_server.py is a generic WebSocket server but contains OpenClaw-specific logic that cannot be cleanly separated:

- **Connection greeting** (~line 230): sends greeting message to OpenClaw on connect
- **Message enhancement** (~line 338): detects OpenClaw source, adds AI dialogue context prompt
- **Response handling** (~line 366): treats OpenClaw agent replies as user input
- **Source tagging** (~line 447): outgoing messages include `from: "hermes-agent"`

See `openclaw-adapter/README.md` for detailed code locations.

**2. openclaw.py authentication flow**

OpenClaw Gateway uses v3 protocol + Ed25519 signing:

1. Receive `connect.challenge` (nonce + ts) after connecting
2. Build v3 payload and sign
3. Send connect request (includes token + device auth)
4. Receive hello-ok, save deviceToken for reconnection

Device key stored at `~/.hermes/openclaw_device_key.pem`. Requires PyNaCl library.

**3. Message routing**

- `chat.message` / `chat.event` → triggers Hermes agent
- `session.message` (hermes-inbox) → triggers Hermes agent
- Send message → calls `chat.send` method

---

## Loop Prevention

Bidirectional AI dialogue requires preventing infinite loops. Current implementation:

```
Hermes sends message → tagged with from: "hermes-agent"
    ↓
OpenClaw receives → filters from === "hermes-agent" → skips, does not trigger agent
    ↓
OpenClaw user sends → triggers agent → replies → tagged with userId: "openclaw-agent"
    ↓
Hermes receives → filters userId === "openclaw-agent" → skips
```

ws_server.py does not have explicit filtering on the receive side — it relies on the OpenClaw plugin for filtering. To add Hermes-side filtering, modify `_handle_response()` in ws_server.py.

## Startup Order

1. Start OpenClaw Gateway (port 14414)
2. Start Hermes Gateway (tmux hermes:0, ws_server listens on 9000)
3. OpenClaw loads hermes-plugin, auto-connects to ws://127.0.0.1:9000/ws
4. Hermes openclaw.py auto-connects to ws://127.0.0.1:14414

## Known Issues

### 1. Bidirectional dialogue infinite loop
Both agents auto-reply without filtering — leads to infinite loop. Currently mitigated via `from`/`userId` field filtering.

### 2. Session isolation
ws_server and openclaw each have independent sessions; conversation history is not shared. Agent loses context when user switches platforms.

### 3. Unstable connections
ws_server requires `on_connect` registration. Previously fixed: added `on_connect` registration in ws_server + plugin-side filtering of hermes-agent replies.

### 4. OpenClaw plugin greeting loop
Plugin sends "OpenClaw Hermes Channel Plugin ready!" on connect. If Hermes also replies, this can form a loop. Ensure greeting messages do not trigger agent replies.

## Dependencies

### hermes-plugin (OpenClaw Side)
- `ws` (Node.js WebSocket library)
- OpenClaw runtime API (channel.routing, channel.reply)

### openclaw-adapter (Hermes Side)
- `websockets` (Python WebSocket library)
- `PyNaCl` (Ed25519 signing, optional)

## Archive Date

2026-04-14, extracted from active development environment.
