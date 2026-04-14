# openclaw-adapter (Hermes Side)

OpenClaw platform adapter for Hermes Gateway. See [top-level README](../README.md) for full documentation.

## Files

| File | Description |
|------|-------------|
| `openclaw.py` | OpenClaw platform adapter (Hermes WS client → OpenClaw Gateway) |
| `ws_server.py` | WS Server platform adapter (OpenClaw plugin connects here) |
| `gateway_platforms_base.py` | BasePlatformAdapter base class (reference) |
| `gateway_config.py` | Configuration system (reference) |
| `gateway_session.py` | Session management (reference) |

## OpenClaw-specific code in ws_server.py

ws_server.py is a generic WebSocket server but contains OpenClaw-specific logic that cannot be cleanly separated:

### 1. Connection greeting (~line 230-240)
```python
# Proactively sends greeting to OpenClaw on connect
greeting = {
    "type": "message",
    "text": "Hey OpenClaw! Hermes is online ...",
    "from": "hermes-agent",
    ...
}
```

### 2. Message enhancement — OpenClaw dialogue context (~line 338-344)
```python
# Detects OpenClaw source, adds AI dialogue scene prompt
if "openclaw" in user_name.lower():
    enhanced_text = f"""[Message from OpenClaw Agent - this is an AI Agent dialogue scenario, engage in meaningful deep exchange...]

{text}"""
```

### 3. Response handling (~line 366-400)
```python
# _handle_response(): treats OpenClaw agent replies as user input
# Extracts text, sessionId, userId, userName
# Adds same AI dialogue context enhancement
```

### 4. Source tagging on send (~line 447-453)
```python
# Messages sent to OpenClaw include from: "hermes-agent" tag
msg = {
    "type": "message",
    "text": content,
    "from": "hermes-agent",  # Used for loop filtering on OpenClaw side
    ...
}
```

## Technical Details

See the "openclaw-adapter (Hermes Side)" section in the top-level README.
