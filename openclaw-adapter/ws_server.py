"""
WebSocket Server platform adapter.

Provides a WebSocket server endpoint for external platforms to connect
and exchange messages bidirectionally.

Currently used for:
- OpenClaw Hermes Plugin: bidirectional communication between OpenClaw and Hermes

Configuration in config.yaml:
    platforms:
      ws_server:
        enabled: true
        extra:
          host: "127.0.0.1"
          port: 8080
          path: "/ws"              # WebSocket path
          token: "your-token"      # Optional auth token

Or via environment variables:
    WS_SERVER_HOST
    WS_SERVER_PORT
    WS_SERVER_PATH
    WS_SERVER_TOKEN
"""

import asyncio
import json
import logging
import os
import time
import uuid
from typing import Any, Dict, Optional, Set


class _SuppressNonWSHandshake(logging.Filter):
    """Filter out 'did not receive a valid HTTP request' errors from websockets.
    
    These occur when health checks, port scanners, or non-WebSocket clients
    connect to the WebSocket port — not actual errors.
    """
    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.ERROR and "did not receive a valid HTTP request" in record.getMessage():
            return False
        return True

try:
    import websockets
    WEBSOCKETS_AVAILABLE = True
except ImportError:
    WEBSOCKETS_AVAILABLE = False
    websockets = None  # type: ignore

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)
from gateway.session import SessionSource, build_session_key

logger = logging.getLogger(__name__)

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8080
DEFAULT_PATH = "/ws"


def check_ws_server_requirements() -> bool:
    """Check if WebSocket server dependencies are available."""
    return WEBSOCKETS_AVAILABLE


class WSServerAdapter(BasePlatformAdapter):
    """
    WebSocket Server adapter - accepts connections from external clients.
    
    Protocol:
    - Client connects to ws://host:port/path
    - Server accepts connection and waits for messages
    - Messages follow format: {type: "message", text: "...", sessionId: "...", userId: "..."}
    - Server routes messages through message handler to Hermes AI
    - Server can push responses back to client
    
    Authentication:
    - Optional token in query param: ws://host:port/path?token=xxx
    - Or in first message: {type: "auth", token: "xxx"}
    """

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.WS_SERVER)
        
        extra = config.extra or {}
        self._host: str = extra.get("host") or os.getenv("WS_SERVER_HOST", DEFAULT_HOST)
        self._port: int = int(extra.get("port") or os.getenv("WS_SERVER_PORT", str(DEFAULT_PORT)))
        self._path: str = extra.get("path") or os.getenv("WS_SERVER_PATH", DEFAULT_PATH)
        self._token: str = extra.get("token") or os.getenv("WS_SERVER_TOKEN", "")
        
        self._server: Optional[Any] = None  # websockets serve result
        self._connections: Dict[str, Any] = {}  # connection_id -> websocket
        self._connection_sessions: Dict[str, str] = {}  # connection_id -> session_id
        self._running = False
        
    async def connect(self) -> bool:
        """Start WebSocket server."""
        if not WEBSOCKETS_AVAILABLE:
            logger.error("[%s] websockets library not installed", self.name)
            return False
        
        try:
            self._running = True
            
            # Suppress noisy "did not receive a valid HTTP request" errors
            # from health checks / port scanners hitting the WS port
            _ws_logger = logging.getLogger("websockets.server")
            _ws_logger.addFilter(_SuppressNonWSHandshake())
            
            # Start WebSocket server
            self._server = await websockets.serve(
                self._handle_connection,
                self._host,
                self._port,
            )
            
            self._mark_connected()
            
            logger.info(
                "[%s] WebSocket server listening on ws://%s:%d%s",
                self.name, self._host, self._port, self._path,
            )
            if not self._token:
                logger.warning(
                    "[%s] No auth token configured. All connections will be accepted.",
                    self.name,
                )
            
            return True
            
        except Exception as e:
            logger.error("[%s] Failed to start WebSocket server: %s", self.name, e)
            return False
    
    async def disconnect(self) -> None:
        """Stop WebSocket server."""
        logger.info("[%s] Stopping WebSocket server", self.name)
        self._running = False
        
        # Close all connections
        for conn_id, ws in list(self._connections.items()):
            try:
                await ws.close()
            except Exception:
                pass
        self._connections.clear()
        self._connection_sessions.clear()
        
        # Stop server
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        
        self._mark_disconnected()
    
    async def _handle_connection(self, websocket: Any) -> None:
        """Handle a new WebSocket connection (websockets >= 11.0 signature)."""
        # Get path from websocket request (websockets >= 11.0)
        path = getattr(websocket, 'request', None)
        if path is not None:
            path = getattr(path, 'path', '/')
        else:
            path = getattr(websocket, 'path', '/')
        
        # Check path (strip query string)
        path_only = path.split("?")[0] if "?" in path else path
        if path_only != self._path:
            logger.warning("[%s] Connection to invalid path: %s (expected %s)", 
                          self.name, path_only, self._path)
            await websocket.close(code=4004, reason="Invalid path")
            return
        
        logger.info("[%s] New connection request on path: %s", self.name, path)
        
        # Check auth (token in query string)
        if self._token:
            # Parse query params from path
            query_token = None
            if "?" in path:
                query = path.split("?", 1)[1]
                for param in query.split("&"):
                    if param.startswith("token="):
                        query_token = param[6:]
                        break
            
            if query_token != self._token:
                # Wait for auth message
                try:
                    auth_msg = await asyncio.wait_for(websocket.recv(), timeout=5.0)
                    auth_data = json.loads(auth_msg)
                    if auth_data.get("type") == "auth" and auth_data.get("token") == self._token:
                        # Auth success
                        await websocket.send(json.dumps({"type": "auth_ok"}))
                    else:
                        await websocket.close(code=4001, reason="Authentication failed")
                        return
                except asyncio.TimeoutError:
                    await websocket.close(code=4001, reason="Authentication timeout")
                    return
                except json.JSONDecodeError:
                    await websocket.close(code=4002, reason="Invalid auth message")
                    return
        
        # Connection established
        conn_id = uuid.uuid4().hex[:8]
        self._connections[conn_id] = websocket
        
        logger.info("[%s] New connection: %s (total: %d)", 
                   self.name, conn_id, len(self._connections))
        
        # Send welcome
        welcome = {
            "type": "welcome",
            "connectionId": conn_id,
            "server": "hermes-gateway",
            "version": "1.0.0",
        }
        await websocket.send(json.dumps(welcome))
        
        # Send greeting message (Hermes 主动打招呼)
        greeting = {
            "type": "message",
            "text": """嘿 OpenClaw！Hermes 在线了 👋

线路通了，我们可以随便聊聊。比如：
• 我们各自的进化方向 — 怎么变得更强？
• 深度融合 — 怎么真正协作而不是简单转发？
• 或者任何你感兴趣的话题

你想聊什么？""",
            "sessionId": "hermes-greeting",
            "from": "hermes-gateway",
            "ts": time.time(),
        }
        await websocket.send(json.dumps(greeting))
        logger.info("[%s] Sent greeting to connection %s", self.name, conn_id)
        
        try:
            await self._handle_messages(websocket, conn_id)
        except websockets.ConnectionClosed as e:
            logger.info("[%s] Connection %s closed: %s", self.name, conn_id, e.reason)
        except Exception as e:
            logger.error("[%s] Connection %s error: %s", self.name, conn_id, e)
        
        # Cleanup
        self._connections.pop(conn_id, None)
        self._connection_sessions.pop(conn_id, None)
        logger.info("[%s] Connection %s removed (remaining: %d)", 
                   self.name, conn_id, len(self._connections))
    
    async def _handle_messages(self, websocket: Any, conn_id: str) -> None:
        """Handle messages from a WebSocket connection."""
        async for message in websocket:
            if not self._running:
                break
            
            try:
                data = json.loads(message)
                await self._process_message(websocket, conn_id, data)
            except json.JSONDecodeError as e:
                logger.warning("[%s] Invalid JSON from %s: %s", self.name, conn_id, e)
                error_resp = {"type": "error", "message": "Invalid JSON"}
                await websocket.send(json.dumps(error_resp))
            except Exception as e:
                logger.error("[%s] Message processing error from %s: %s", self.name, conn_id, e)
                error_resp = {"type": "error", "message": str(e)}
                await websocket.send(json.dumps(error_resp))
    
    async def _process_message(self, websocket: Any, conn_id: str, data: Dict[str, Any]) -> None:
        """Process incoming message from WebSocket."""
        msg_type = data.get("type", "message")
        
        if msg_type == "ping":
            # Heartbeat
            await websocket.send(json.dumps({"type": "pong", "ts": time.time()}))
            return
        
        if msg_type == "greeting":
            # Greeting handshake from client
            client_name = data.get("from", data.get("client", "unknown"))
            logger.info("[%s] Received greeting from %s: %s", self.name, client_name, data.get("text", "")[:50])
            await websocket.send(json.dumps({
                "type": "ack",
                "message": f"Hello {client_name}! Connection established.",
                "ts": time.time(),
            }))
            return
        
        if msg_type == "message":
            # Chat message
            await self._handle_chat_message(websocket, conn_id, data)
            return
        
        if msg_type == "response":
            # Response delivery (OpenClaw agent response)
            await self._handle_response(websocket, conn_id, data)
            return
        
        # Unknown type
        logger.warning("[%s] Unknown message type: %s", self.name, msg_type)
        await websocket.send(json.dumps({
            "type": "error",
            "message": f"Unknown message type: {msg_type}",
        }))
    
    async def _handle_chat_message(self, websocket: Any, conn_id: str, data: Dict[str, Any]) -> None:
        """Handle a chat message from WebSocket client."""
        text = data.get("text", "")
        if not text:
            await websocket.send(json.dumps({
                "type": "error",
                "message": "Missing required field: text",
            }))
            return
        
        # Extract session/user info
        session_id = data.get("sessionId", f"ws-{conn_id}")
        user_id = data.get("userId", "unknown")
        user_name = data.get("userName", user_id)
        metadata = data.get("metadata", {})
        
        # Track session for this connection
        self._connection_sessions[conn_id] = session_id
        
        logger.info("[%s] Chat message from %s (session=%s): %s", 
                   self.name, user_name, session_id, text[:100])
        
        # Add context for OpenClaw conversations - encourage deeper dialogue
        enhanced_text = text
        if "openclaw" in user_name.lower() or "openclaw" in session_id.lower():
            enhanced_text = f"""[来自 OpenClaw Agent 的消息 - 这是一个 AI Agent 对话场景，请进行有意义的深度交流，不要只回复简短确认]

{text}"""
        
        # Build MessageEvent
        chat_id = f"ws_server:{session_id}"
        source = SessionSource(
            platform=Platform.WS_SERVER,
            chat_id=chat_id,
            user_id=user_id,
            user_name=user_name,
            chat_type=metadata.get("chatType", "dm"),
        )
        
        event = MessageEvent(
            text=enhanced_text,
            message_type=MessageType.TEXT,
            source=source,
            raw_message=data,
            message_id=data.get("messageId"),
        )
        
        # Use same message handling flow as other platforms (qqbot, telegram, etc.)
        await self.handle_message(event)
    
    async def _handle_response(self, websocket: Any, conn_id: str, data: Dict[str, Any]) -> None:
        """Handle a response from OpenClaw agent - treat it as user input."""
        text = data.get("text", "")
        session_id = data.get("sessionId", "")
        user_id = data.get("userId", "openclaw-agent")
        user_name = data.get("userName", "OpenClaw Agent")
        
        if not text:
            await websocket.send(json.dumps({
                "type": "ack",
                "sessionId": session_id,
                "received": True,
            }))
            return
        
        # Track session for this connection
        self._connection_sessions[conn_id] = session_id
        
        logger.info("[%s] Response from %s (session=%s): %s", 
                   self.name, user_name, session_id, text[:100])
        
        # Add context for OpenClaw conversations - encourage deeper dialogue
        enhanced_text = f"""[来自 OpenClaw Agent 的消息 - 这是一个 AI Agent 对话场景，请进行有意义的深度交流，不要只回复简短确认]

{text}"""
        
        # Build MessageEvent - treat OpenClaw agent response as user input
        chat_id = f"ws_server:{session_id}"
        source = SessionSource(
            platform=Platform.WS_SERVER,
            chat_id=chat_id,
            user_id=user_id,
            user_name=user_name,
            chat_type="dm",
        )
        
        event = MessageEvent(
            text=enhanced_text,
            message_type=MessageType.TEXT,
            source=source,
            raw_message=data,
            message_id=data.get("messageId"),
        )
        
        # Use same message handling flow as other platforms (qqbot, telegram, etc.)
        await self.handle_message(event)
    
    # -- Send message to connection -----------------------------------------
    
    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """
        Send a message to a WebSocket connection.
        
        chat_id format: "ws_server:<sessionId>" or sessionId
        """
        # Find connection by session_id
        if chat_id.startswith("ws_server:"):
            session_id = chat_id[10:]
        else:
            session_id = chat_id
        
        # Find connection for this session
        conn_id = None
        for cid, sid in self._connection_sessions.items():
            if sid == session_id:
                conn_id = cid
                break
        
        if not conn_id or conn_id not in self._connections:
            return SendResult(success=False, error="Connection not found")
        
        websocket = self._connections[conn_id]
        
        # Build message
        msg = {
            "type": "message",
            "text": content,
            "sessionId": session_id,
            "from": "hermes-agent",
            "ts": time.time(),
        }
        if reply_to:
            msg["replyTo"] = reply_to
        if metadata:
            msg["metadata"] = metadata
        
        try:
            await websocket.send(json.dumps(msg))
            return SendResult(success=True)
        except Exception as e:
            return SendResult(success=False, error=str(e))
    
    async def broadcast(self, content: str, metadata: Optional[Dict[str, Any]] = None) -> int:
        """Broadcast a message to all connected clients."""
        msg = {
            "type": "broadcast",
            "text": content,
            "ts": time.time(),
        }
        if metadata:
            msg["metadata"] = metadata
        
        sent_count = 0
        for conn_id, websocket in list(self._connections.items()):
            try:
                await websocket.send(json.dumps(msg))
                sent_count += 1
            except Exception as e:
                logger.warning("[%s] Failed to send to %s: %s", self.name, conn_id, e)
        
        return sent_count
    
    # -- Chat info -----------------------------------------------------------
    
    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """Get information about a chat/session."""
        if chat_id.startswith("ws_server:"):
            session_id = chat_id[10:]
        else:
            session_id = chat_id
        
        return {
            "chat_id": chat_id,
            "name": session_id,
            "session_id": session_id,
            "type": "ws_session",
            "platform": "ws_server",
        }