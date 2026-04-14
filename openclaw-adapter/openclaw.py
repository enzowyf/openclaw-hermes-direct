"""
OpenClaw Gateway platform adapter.

Hermes connects as a WebSocket client to OpenClaw Gateway, enabling
bidirectional communication:
- Hermes receives chat events from OpenClaw (users chatting via webchat UI)
- Hermes can send messages to OpenClaw channels/sessions
- Hermes can call OpenClaw Gateway methods (health, status, models.list, etc.)

Configuration in config.yaml:
    platforms:
      openclaw:
        enabled: true
        extra:
          gateway_url: "ws://10.1.0.8:14414"      # REQUIRED (no /ws suffix)
          token: "your-gateway-token"              # REQUIRED (use gateway.auth.token)
          client_id: "cli"                         # MUST be predefined constant: "cli"|"webchat"|etc
          client_mode: "cli"                       # MUST be predefined constant: "cli"|"node"|"ui"|"webchat"|"backend"
          protocol_version: 3                      # optional, default: 3
          scopes: ["operator"]                      # required for chat.send/hermes.message

Or via environment variables:
    OPENCLAW_GATEWAY_URL (required)
    OPENCLAW_GATEWAY_TOKEN (required)
"""

import asyncio
import base64
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import websockets
    WEBSOCKETS_AVAILABLE = True
except ImportError:
    WEBSOCKETS_AVAILABLE = False
    websockets = None  # type: ignore

try:
    from nacl.signing import SigningKey, VerifyKey
    from nacl.encoding import RawEncoder
    NACL_AVAILABLE = True
except ImportError:
    NACL_AVAILABLE = False
    SigningKey = None  # type: ignore

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)
from gateway.session import SessionSource, build_session_key

logger = logging.getLogger(__name__)

RECONNECT_BACKOFF = [2, 5, 10, 30, 60]


def check_openclaw_requirements() -> bool:
    """Check if OpenClaw dependencies and configuration are available."""
    if not WEBSOCKETS_AVAILABLE:
        return False
    # Check required config via env vars (same pattern as qqbot)
    if not os.getenv("OPENCLAW_GATEWAY_URL") or not os.getenv("OPENCLAW_GATEWAY_TOKEN"):
        return False
    return True


class OpenClawAdapter(BasePlatformAdapter):
    """
    OpenClaw Gateway adapter - WebSocket client for bidirectional communication.
    
    Connection flow:
    1. Connect to WebSocket URL
    2. Server sends connect.challenge event (nonce)
    3. Client sends connect request (auth with token)
    4. Server returns hello-ok with features/methods
    
    Message format:
    - Request: {type: "req", id, method, params}
    - Response: {type: "res", id, ok, payload|error}
    - Event: {type: "event", event, payload}
    """

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.OPENCLAW)

        extra = config.extra or {}
        self._gateway_url: str = extra.get("gateway_url") or os.getenv("OPENCLAW_GATEWAY_URL", "")
        self._token: str = extra.get("token") or os.getenv("OPENCLAW_GATEWAY_TOKEN", "")
        self._client_id: str = extra.get("client_id") or "cli"
        self._client_mode: str = extra.get("client_mode") or "cli"  # must be predefined constant: "cli"|"node"|"ui"|"webchat"|"backend"|"test"|"probe"
        self._protocol_version: int = extra.get("protocol_version", 3)
        # Default scope for operator role - required for hermes.message and chat.send
        self._scopes: List[str] = extra.get("scopes", ["operator.read", "operator.write"])

        self._ws: Optional[Any] = None  # websockets.WebSocketClientProtocol
        self._ws_task: Optional[asyncio.Task] = None
        self._request_id: int = 0
        self._pending_requests: Dict[str, asyncio.Future] = {}
        self._session_id: Optional[str] = None
        self._reconnect_attempts: int = 0
        self._features: Dict[str, Any] = {}
        self._methods: List[str] = []
        
        # Device Auth (Ed25519)
        self._signing_key: Optional[Any] = None  # nacl.signing.SigningKey
        self._challenge_nonce: Optional[str] = None
        self._challenge_ts: Optional[int] = None
        self._device_key_path: Path = Path.home() / ".hermes" / "openclaw_device_key.pem"
        self._device_token: Optional[str] = None  # For reconnection
        self._load_or_create_device_key()
        
    def _load_or_create_device_key(self) -> None:
        """Load existing Ed25519 key or create a new one for device auth."""
        if not NACL_AVAILABLE:
            logger.warning("[%s] PyNaCl not installed, device auth disabled", self.name)
            return
        
        try:
            if self._device_key_path.exists():
                # Load existing key (32 bytes raw)
                key_bytes = self._device_key_path.read_bytes()
                self._signing_key = SigningKey(key_bytes)
                logger.info("[%s] Loaded device key from %s", self.name, self._device_key_path)
            else:
                # Create new key
                self._signing_key = SigningKey.generate()
                self._device_key_path.parent.mkdir(parents=True, exist_ok=True)
                self._device_key_path.write_bytes(bytes(self._signing_key))
                self._device_key_path.chmod(0o600)  # Secure permissions
                logger.info("[%s] Created new device key at %s", self.name, self._device_key_path)
        except Exception as e:
            logger.error("[%s] Failed to load/create device key: %s", self.name, e)
            self._signing_key = None

    def _get_device_id(self) -> str:
        """Get device ID as SHA256 fingerprint of public key (full 64-char hex string)."""
        if not self._signing_key:
            return f"hermes-{uuid.uuid4().hex}"
        import hashlib
        pub_key_bytes = bytes(self._signing_key.verify_key)
        # Gateway uses FULL SHA256 hex digest (64 chars), not truncated [:16]
        return hashlib.sha256(pub_key_bytes).hexdigest()

    def _get_public_key_base64(self) -> Optional[str]:
        """Get the base64-encoded public key for device auth."""
        if not self._signing_key:
            return None
        verify_key = self._signing_key.verify_key
        return base64.b64encode(bytes(verify_key)).decode('utf-8')

    def _build_device_auth_payload_v2(self, nonce: str, ts: int, token: str = "") -> str:
        """
        Build v2 payload per OpenClaw Gateway server.impl:
        Format: "v2|{deviceId}|{clientId}|{clientMode}|{role}|{scopes}|{signedAtMs}|{token}|{nonce}"
        """
        device_id = self._get_device_id()
        scopes_str = ",".join(self._scopes)
        return "|".join([
            "v2",
            device_id,
            self._client_id,
            self._client_mode,
            "operator",  # role
            scopes_str,
            str(ts),
            token,
            nonce
        ])
    
    def _build_device_auth_payload_v3(self, nonce: str, ts: int, token: str = "", platform: str = "server", device_family: str = "") -> str:
        """
        Build v3 payload per OpenClaw Gateway server.impl:
        Format: "v3|{deviceId}|{clientId}|{clientMode}|{role}|{scopes}|{signedAtMs}|{token}|{nonce}|{platform}|{deviceFamily}"
        """
        device_id = self._get_device_id()
        scopes_str = ",".join(self._scopes)
        # Normalize platform/deviceFamily (empty string if not provided)
        platform_norm = platform or ""
        device_family_norm = device_family or ""
        return "|".join([
            "v3",
            device_id,
            self._client_id,
            self._client_mode,
            "operator",  # role
            scopes_str,
            str(ts),
            token,
            nonce,
            platform_norm,
            device_family_norm
        ])
    
    def _sign_challenge(self, nonce: str, ts: int, token: str = "") -> Optional[str]:
        """
        Sign challenge with correct payload format per Gateway implementation.
        Gateway tries v3 first, then v2.
        """
        if not self._signing_key:
            return None
        try:
            # Build v3 payload (Gateway tries v3 first)
            payload_str = self._build_device_auth_payload_v3(nonce, ts, token)
            logger.debug("[%s] Signing v3 payload: %s", self.name, payload_str)
            
            # Ed25519 sign
            signed = self._signing_key.sign(payload_str.encode('utf-8'), encoder=RawEncoder)
            signature = signed.signature
            
            # Base64 encode (Gateway accepts both base64 and base64url)
            return base64.b64encode(bytes(signature)).decode('utf-8')
        except Exception as e:
            logger.error("[%s] Failed to sign challenge: %s", self.name, e)
            return None

    # -- Connection lifecycle -----------------------------------------------

    async def connect(self) -> bool:
        """Connect to OpenClaw Gateway via WebSocket."""
        if not WEBSOCKETS_AVAILABLE:
            logger.error("[%s] websockets library not installed", self.name)
            return False

        if not self._gateway_url:
            logger.error("[%s] Missing gateway_url in config (extra.gateway_url or OPENCLAW_GATEWAY_URL)", self.name)
            return False

        if not self._token:
            logger.error("[%s] Missing token in config (extra.token or OPENCLAW_GATEWAY_TOKEN)", self.name)
            return False

        logger.info("[%s] Connecting to OpenClaw Gateway: %s", self.name, self._gateway_url)

        try:
            self._ws_task = asyncio.create_task(self._run_gateway_loop())
            return True
        except Exception as e:
            logger.error("[%s] Failed to start gateway loop: %s", self.name, e)
            return False

    async def disconnect(self) -> None:
        """Disconnect from OpenClaw Gateway."""
        logger.info("[%s] Disconnecting from OpenClaw Gateway", self.name)
        self._running = False

        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

        if self._ws_task:
            try:
                self._ws_task.cancel()
                await asyncio.wait_for(self._ws_task, timeout=2)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass
            self._ws_task = None

        self._mark_disconnected()

    async def _run_gateway_loop(self) -> None:
        """Main gateway connection loop with reconnect handling."""
        while True:
            try:
                await self._connect_gateway()
                self._reconnect_attempts = 0
                # Connection successful, now handle messages
                await self._handle_messages()
            except Exception as e:
                logger.error("[%s] Gateway connection error: %s", self.name, e)
                self._mark_disconnected()

            if not self._running:
                break

            # Reconnect with backoff
            backoff = RECONNECT_BACKOFF[min(self._reconnect_attempts, len(RECONNECT_BACKOFF) - 1)]
            logger.info("[%s] Reconnecting in %ds...", self.name, backoff)
            self._reconnect_attempts += 1
            await asyncio.sleep(backoff)

    async def _connect_gateway(self) -> None:
        """Connect to WebSocket and complete handshake."""
        import websockets

        logger.debug("[%s] Connecting to WebSocket: %s", self.name, self._gateway_url)

        async with websockets.connect(self._gateway_url) as ws:
            self._ws = ws
            logger.debug("[%s] WebSocket connected, waiting for challenge...", self.name)

            # Step 1: Wait for server challenge
            challenge_raw = await ws.recv()
            challenge = json.loads(challenge_raw)
            logger.info("[%s] Received challenge: %s", self.name, challenge.get("event"))

            if challenge.get("type") != "event" or challenge.get("event") != "connect.challenge":
                raise ValueError(f"Expected connect.challenge, got: {challenge}")

            nonce = challenge.get("payload", {}).get("nonce")
            challenge_ts = challenge.get("payload", {}).get("ts")
            if not nonce:
                raise ValueError("Challenge missing nonce")
            
            # Store challenge info for device auth
            self._challenge_nonce = nonce
            self._challenge_ts = challenge_ts

            # Step 2: Send connect request with device auth
            self._request_id += 1
            params = {
                "minProtocol": self._protocol_version,
                "maxProtocol": self._protocol_version,
                "client": {
                    "id": self._client_id,         # MUST be predefined constant: "cli"|"webchat"|etc
                    "version": "1.0.0",
                    "platform": "server",          # Recommended: "server" for backend processes
                    "mode": self._client_mode,     # MUST be predefined constant: "cli"|"node"|"ui"|"webchat"|"backend"
                },
                "role": "operator",
                "scopes": self._scopes,            # ["operator"]
                "caps": [],                        # Capability declarations (empty for operator)
                "commands": [],                    # Supported commands (empty for operator)
                "permissions": {},                 # Additional permissions
                "auth": {
                    "token": self._token,
                },
                "locale": "zh-CN",
                "userAgent": "hermes/1.0.0",
            }
            
            # Add device auth if available
            if self._signing_key and challenge_ts:
                signature = self._sign_challenge(nonce, challenge_ts, self._token)  # Must include auth.token!
                if signature:
                    device_id = self._get_device_id()
                    pub_key_b64 = self._get_public_key_base64()
                    params["device"] = {
                        "id": device_id,
                        "publicKey": pub_key_b64,
                        "signature": signature,
                        "signedAt": challenge_ts,
                        "nonce": nonce
                    }
                    logger.info("[%s] Added device auth: deviceId=%s", self.name, device_id)
                else:
                    logger.warning("[%s] Failed to sign challenge, proceeding without device auth", self.name)
            elif self._device_token:
                # Use saved device token for reconnection
                params["auth"]["deviceToken"] = self._device_token
                logger.info("[%s] Using saved device token for reconnection", self.name)
            else:
                logger.warning("[%s] No device auth available, operator scope may be denied", self.name)
            
            connect_req = {
                "type": "req",
                "id": str(self._request_id),
                "method": "connect",
                "params": params,
            }

            logger.info("[%s] Sending connect request with scopes=%s, role=%s, device_auth=%s...", 
                        self.name, params.get("scopes"), params.get("role"), "device" in params)
            logger.debug("[%s] Full connect request: %s", self.name, json.dumps(connect_req, indent=2))
            await ws.send(json.dumps(connect_req))

            # Step 3: Wait for hello-ok
            hello_raw = await ws.recv()
            hello = json.loads(hello_raw)
            logger.info("[%s] Received response: ok=%s", self.name, hello.get("ok"))
            logger.debug("[%s] Full response: %s", self.name, json.dumps(hello, indent=2)[:1000])

            if not hello.get("ok"):
                error = hello.get("error", "Unknown error")
                raise ValueError(f"Connect failed: {error}")

            payload = hello.get("payload", {})
            # OpenClaw hello-ok payload structure:
            # {type: "hello-ok", protocol: 3, server: {version, connId}, features: {methods: [...]}}
            # Also save deviceToken for reconnection if present
            if isinstance(payload, dict):
                self._session_id = payload.get("server", {}).get("connId")
                # Save device token for reconnection
                auth_info = payload.get("auth", {})
                if isinstance(auth_info, dict):
                    device_token = auth_info.get("deviceToken")
                    if device_token:
                        self._device_token = device_token
                        logger.info("[%s] Received deviceToken for future reconnection", self.name)
                
                features = payload.get("features", {})
                if isinstance(features, dict):
                    self._methods = features.get("methods", [])
                    # Log granted scopes
                    granted_scopes = features.get("scopes", [])
                    logger.info("[%s] Granted scopes: %s", self.name, granted_scopes)
                else:
                    self._methods = []
            else:
                self._methods = payload if isinstance(payload, list) else []

            logger.info("[%s] Connected! sessionId=%s, methods=%s", 
                        self.name, self._session_id, self._methods[:10])

            self._mark_connected()

            # Now handle incoming messages
            await self._handle_messages()

    async def _handle_messages(self) -> None:
        """Handle incoming WebSocket messages."""
        if not self._ws:
            return

        # Subscribe to hermes-inbox session after connection
        try:
            await self._subscribe_hermes_inbox()
        except Exception as e:
            logger.warning("[%s] Failed to subscribe hermes-inbox: %s", self.name, e)

        try:
            async for message in self._ws:
                if not self._running:
                    break

                try:
                    data = json.loads(message)
                    await self._process_message(data)
                except json.JSONDecodeError as e:
                    logger.warning("[%s] Invalid JSON: %s", self.name, e)
                except Exception as e:
                    logger.error("[%s] Message processing error: %s", self.name, e)
        except websockets.ConnectionClosed as e:
            logger.warning("[%s] WebSocket closed: %s", self.name, e.reason)
            self._mark_disconnected()

    async def _process_message(self, data: Dict[str, Any]) -> None:
        """Process incoming message from OpenClaw."""
        msg_type = data.get("type")

        if msg_type == "res":
            # Response to our request
            request_id = data.get("id")
            if request_id in self._pending_requests:
                future = self._pending_requests.pop(request_id)
                if not future.cancelled():
                    future.set_result(data)
            else:
                logger.debug("[%s] Got response for unknown request: %s", self.name, request_id)

        elif msg_type == "event":
            # Server-pushed event
            event_name = data.get("event")
            payload = data.get("payload", {})
            logger.debug("[%s] Event: %s", self.name, event_name)
            await self._handle_event(event_name, payload)

        else:
            logger.warning("[%s] Unknown message type: %s", self.name, msg_type)

    async def _handle_event(self, event: str, payload: Dict[str, Any]) -> None:
        """Handle server-pushed event."""
        if event == "session.message":
            # Hermes inbox message from session transcript
            await self._handle_session_message(payload)
        elif event == "chat.message" or event == "chat.event":
            # User sent a message via OpenClaw webchat
            await self._handle_chat_event(payload)
        elif event == "connect.challenge":
            # Server requesting re-auth (rare)
            logger.info("[%s] Re-challenge received, reconnecting...", self.name)
            self._mark_disconnected()
        elif event == "disconnect":
            # Server forcing disconnect
            logger.warning("[%s] Server forced disconnect: %s", self.name, payload.get("reason"))
            self._mark_disconnected()
        else:
            logger.debug("[%s] Unhandled event: %s", self.name, event)

    async def _handle_chat_event(self, payload: Dict[str, Any]) -> None:
        """Handle chat message event from OpenClaw."""
        # Extract message details
        session_id = payload.get("sessionId") or payload.get("channelId")
        message_id = payload.get("messageId") or payload.get("id")
        text = payload.get("text") or payload.get("content") or ""
        user_id = payload.get("userId") or payload.get("senderId") or "unknown"
        user_name = payload.get("userName") or payload.get("senderName") or user_id

        if not session_id or not text:
            logger.debug("[%s] Chat event missing sessionId or text: %s", self.name, payload)
            return

        logger.info("[%s] Chat message from %s in session %s: %s", 
                    self.name, user_name, session_id, text[:100])

        # Build MessageEvent
        chat_id = f"openclaw:{session_id}"
        source = SessionSource(
            platform=Platform.OPENCLAW,
            chat_id=chat_id,
            user_id=user_id,
            user_display_name=user_name,
        )

        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=source,
            raw_message=payload,
            message_id=message_id,
        )

        # Dispatch to message handler
        if self._message_handler:
            try:
                await self._message_handler(event)
            except Exception as e:
                logger.error("[%s] Message handler error: %s", self.name, e)

    async def _handle_session_message(self, payload: Dict[str, Any]) -> None:
        """Handle session.message event from hermes-inbox session."""
        session_key = payload.get("sessionKey")
        if session_key != "hermes-inbox":
            return

        message = payload.get("message", {})
        content = message.get("content")

        # Parse content (may be array or string)
        if isinstance(content, list):
            text = "".join([c.get("text", "") for c in content if c.get("type") == "text"])
        else:
            text = str(content or "")

        # Remove label prefix if present
        if text.startswith("[From OpenClaw] "):
            text = text[len("[From OpenClaw] "):]
        elif text.startswith("[From OpenClaw] "):
            text = text[len("[From OpenClaw] "):]

        if not text.strip():
            logger.debug("[%s] Empty hermes-inbox message", self.name)
            return

        logger.info("[%s] Hermes inbox message: %s", self.name, text[:100])

        # Trigger Hermes AI
        if self._message_handler:
            event = MessageEvent(
                text=text,
                message_type=MessageType.TEXT,
                source=SessionSource(
                    platform=Platform.OPENCLAW,
                    chat_id="hermes-inbox",
                    user_id="openclaw",
                    user_display_name="OpenClaw",
                ),
                raw_message=payload,
            )
            try:
                await self._message_handler(event)
            except Exception as e:
                logger.error("[%s] Hermes handler error: %s", self.name, e)

    async def _call_method(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Call Gateway method via WebSocket and wait for response."""
        if not self._ws:
            raise RuntimeError("Not connected")

        self._request_id += 1
        request_id = str(self._request_id)

        req = {
            "type": "req",
            "id": request_id,
            "method": method,
            "params": params,
        }

        future = asyncio.Future()
        self._pending_requests[request_id] = future

        await self._ws.send(json.dumps(req))

        try:
            response = await asyncio.wait_for(future, timeout=30)
            if response.get("ok"):
                return response.get("payload", {})
            else:
                error = response.get("error", {})
                raise RuntimeError(f"Method {method} failed: {error.get('message', error)}")
        except asyncio.TimeoutError:
            self._pending_requests.pop(request_id, None)
            raise RuntimeError(f"Method {method} timed out")

    async def _subscribe_hermes_inbox(self) -> None:
        """Create and subscribe to hermes-inbox session."""
        # Create session if needed
        try:
            result = await self._call_method("sessions.create", {
                "key": "hermes-inbox",
                "label": "Hermes Inbox",
            })
            logger.info("[%s] Created hermes-inbox session: %s", self.name, result.get("key"))
        except Exception as e:
            logger.debug("[%s] Session may already exist: %s", self.name, e)

        # Subscribe to session messages
        try:
            result = await self._call_method("sessions.messages.subscribe", {
                "key": "hermes-inbox",
            })
            logger.info("[%s] Subscribed to hermes-inbox: %s", self.name, result.get("subscribed"))
        except Exception as e:
            logger.warning("[%s] Failed to subscribe: %s", self.name, e)

    # -- Send message -------------------------------------------------------

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> SendResult:
        """
        Send a message to an OpenClaw session/channel.
        
        chat_id format: "openclaw:<sessionId>" or just sessionId
        """
        if not self._running or not self._ws:
            return SendResult(success=False, error="Not connected")

        # Parse session ID from chat_id
        if chat_id.startswith("openclaw:"):
            session_id = chat_id[9:]
        else:
            session_id = chat_id

        # Build chat.send request
        self._request_id += 1
        request_id = str(self._request_id)

        params = {
            "sessionId": session_id,
            "text": content,
        }
        if reply_to:
            params["replyTo"] = reply_to
        if metadata:
            params["metadata"] = metadata

        req = {
            "type": "req",
            "id": request_id,
            "method": "chat.send",
            "params": params,
        }

        # Send and wait for response
        try:
            future = asyncio.Future()
            self._pending_requests[request_id] = future

            await self._ws.send(json.dumps(req))

            # Wait for response with timeout
            response = await asyncio.wait_for(future, timeout=10.0)

            if response.get("ok"):
                payload = response.get("payload", {})
                return SendResult(
                    status="success",
                    message_id=payload.get("messageId"),
                )
            else:
                error = response.get("error", "Unknown error")
                return SendResult(success=False, error=error)

        except asyncio.TimeoutError:
            self._pending_requests.pop(request_id, None)
            return SendResult(success=False, error="Request timeout")
        except Exception as e:
            self._pending_requests.pop(request_id, None)
            return SendResult(success=False, error=str(e))

    # -- Gateway methods -----------------------------------------------------

    async def call_method(self, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Call any OpenClaw Gateway method.
        
        Returns: {ok: bool, payload: ...|error: ...}
        """
        if not self._running or not self._ws:
            return {"ok": False, "error": "Not connected"}

        self._request_id += 1
        request_id = str(self._request_id)

        req = {
            "type": "req",
            "id": request_id,
            "method": method,
            "params": params or {},
        }

        try:
            future = asyncio.Future()
            self._pending_requests[request_id] = future

            await self._ws.send(json.dumps(req))
            response = await asyncio.wait_for(future, timeout=10.0)
            return response

        except asyncio.TimeoutError:
            self._pending_requests.pop(request_id, None)
            return {"ok": False, "error": "Timeout"}
        except Exception as e:
            self._pending_requests.pop(request_id, None)
            return {"ok": False, "error": str(e)}

    async def get_health(self) -> Dict[str, Any]:
        """Call health method."""
        return await self.call_method("health")

    async def get_status(self) -> Dict[str, Any]:
        """Call status method."""
        return await self.call_method("status")

    async def list_models(self) -> Dict[str, Any]:
        """Call models.list method."""
        return await self.call_method("models.list")

    async def list_sessions(self) -> Dict[str, Any]:
        """Call sessions.list method."""
        return await self.call_method("sessions.list")

    async def list_channels(self) -> Dict[str, Any]:
        """Call channels.list method."""
        return await self.call_method("channels.list")

    # -- Chat info (required by base class) --------------------------------

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """
        Get information about a chat/session.
        
        OpenClaw doesn't have a dedicated chat.info method, so we return
        minimal info based on session ID.
        """
        if chat_id.startswith("openclaw:"):
            session_id = chat_id[9:]
        else:
            session_id = chat_id

        return {
            "chat_id": chat_id,
            "name": session_id,
            "session_id": session_id,
            "type": "session",
            "platform": "openclaw",
        }