# Hermes Plugin for OpenClaw

Bidirectional communication between OpenClaw and Hermes AI agent via WebSocket.

## Architecture

```
OpenClaw Hermes Plugin (WebSocket client)
         ↓
ws://127.0.0.1:9000/ws
         ↓
Hermes Gateway (WebSocket server)
         ↓
Hermes AI Agent
```

## Features

- **WebSocket Client**: Connects to Hermes Gateway WebSocket server
- **Gateway Methods**: `hermes.message`, `hermes.command` - Call from OpenClaw to send messages/commands to Hermes
- **Tool**: `hermes_tool` - AI can actively call Hermes for extended capabilities
- **Auto Reconnect**: Automatic reconnection with exponential backoff

## Installation

1. Copy plugin to OpenClaw extensions directory:
   ```bash
   cp -r ~/workspace/hermes-plugin ~/.openclaw/extensions/hermes
   ```

2. Install dependencies:
   ```bash
   cd ~/.openclaw/extensions/hermes
   npm install
   ```

3. Configure in OpenClaw config (JSON):
   ```json
   {
     "hermes": {
       "ws_url": "ws://127.0.0.1:9000/ws",
       "token": "your-hermes-token",
       "reconnect_interval": 5,
       "enabled": true
     }
   }
   ```

4. Restart OpenClaw

## Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `ws_url` | string | `ws://127.0.0.1:9000/ws` | Hermes WebSocket server URL |
| `token` | string | `""` | Auth token for Hermes (optional) |
| `reconnect_interval` | number | 5 | Reconnect interval in seconds |
| `enabled` | boolean | true | Enable/disable integration |

Environment variables:
- `HERMES_WS_URL` - Overrides `ws_url` config
- `HERMES_TOKEN` - Overrides `token` config

## Gateway Methods

### `hermes.message`

Send a message to Hermes AI agent.

**Params:**
```json
{
  "text": "Hello from OpenClaw!",
  "sessionId": "session-123",
  "userId": "user-456",
  "userName": "User Name",
  "metadata": {}
}
```

### `hermes.command`

Execute a command on Hermes.

**Params:**
```json
{
  "command": "status",
  "args": []
}
```

## Tool: `hermes_tool`

AI can call this tool to request Hermes capabilities:

```json
{
  "action": "search",
  "query": "Find documentation about OpenClaw plugins",
  "context": {}
}
```

## WebSocket Protocol

### Connection Flow

1. Plugin connects to `ws://127.0.0.1:9000/ws`
2. Server sends `welcome` message with `connectionId`
3. Plugin can send `auth` message if token configured
4. Server confirms with `auth_ok`

### Message Types

**Client → Server:**
- `{type: "message", text, sessionId, userId, ...}` - Chat message
- `{type: "command", command, args}` - Execute command
- `{type: "tool_call", action, query, context}` - Tool invocation
- `{type: "ping"}` - Heartbeat

**Server → Client:**
- `{type: "welcome", connectionId, server, version}` - Connection established
- `{type: "auth_ok"}` - Authentication successful
- `{type: "response", text, sessionId}` - AI response
- `{type: "message", text, ...}` - System message/notification
- `{type: "pong", ts}` - Heartbeat response
- `{type: "error", message}` - Error

## Hermes Gateway Setup

Hermes Gateway runs the WebSocket server. Configure in `~/.hermes/config.yaml`:

```yaml
platforms:
  ws_server:
    enabled: true
    extra:
      host: 127.0.0.1
      port: 9000
      path: /ws
      token: <your-token>  # Optional
```

Start Hermes Gateway:
```bash
hermes gateway run
```

## Development

Build:
```bash
npm run build
```

Type check:
```bash
npm run typecheck
```