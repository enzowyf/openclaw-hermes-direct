/**
 * Hermes Plugin for OpenClaw - WebSocket Channel Plugin
 *
 * 将 Hermes Gateway 作为消息渠道接入 OpenClaw agent
 */

import WebSocket from "ws";

interface HermesConfig {
  enabled?: boolean;
  ws_url?: string;
  token?: string;
}

const DEFAULT_CONFIG: HermesConfig = {
  enabled: true,
  ws_url: process.env.HERMES_WS_URL || "ws://127.0.0.1:9000/ws",
  token: process.env.HERMES_TOKEN || "",
};

const CHANNEL_KEY = "hermes";
const HERMES_SESSION_KEY = "hermes-inbox";

let wsClient: WebSocket | null = null;
let reconnectTimer: NodeJS.Timeout | null = null;
let isConnected = false;
let runtime: any = null;

/**
 * 处理 Hermes 发来的消息 - 使用 channel reply pipeline 触发 agent
 */
async function handleHermesIncomingMessage(
  msg: any,
  logger: { info: (msg: string) => void; error: (msg: string) => void; warn: (msg: string) => void }
): Promise<void> {
  const text = msg.text;
  const sessionId = msg.sessionId || HERMES_SESSION_KEY;
  const userId = msg.userId || "hermes-user";
  
  logger.info(`Processing Hermes message for session ${sessionId}: ${text.slice(0, 50)}...`);
  
  if (!runtime) {
    logger.error("Runtime not available");
    return;
  }
  
  try {
    const cfg = runtime.config.loadConfig();
    
    // 解析路由
    const route = runtime.channel.routing.resolveAgentRoute({
      cfg,
      channel: CHANNEL_KEY,
      accountId: "default",
      peer: { kind: "direct", id: sessionId },
    });
    
    logger.info(`Route resolved: sessionKey=${route?.sessionKey}, agentId=${route?.agentId}`);
    
    // 构建 inbound context
    const ctxPayload = runtime.channel.reply.finalizeInboundContext({
      Body: text,
      RawBody: text,
      From: `user:${userId}`,
      To: `${CHANNEL_KEY}:default`,
      Channel: CHANNEL_KEY,
      ChatType: "direct",
      SessionKey: route?.sessionKey ?? `user:${userId}`,
      AccountId: route?.accountId ?? "default",
      SenderId: userId,
      SenderName: msg.userName || userId,
      Provider: CHANNEL_KEY,
      Surface: CHANNEL_KEY,
      MessageSid: msg.messageId || `hermes-${Date.now()}`,
      Timestamp: Date.now(),
      OriginatingChannel: CHANNEL_KEY,
      OriginatingTo: `user:${userId}`,
      CommandAuthorized: true,
    });
    
    logger.info(`Inbound context created: ${JSON.stringify(ctxPayload).slice(0, 100)}...`);
    
    // 分发给 AI engine
    await runtime.channel.reply.dispatchReplyWithBufferedBlockDispatcher({
      ctx: ctxPayload,
      cfg,
      dispatcherOptions: {
        deliver: async (payload: any, info: any) => {
          const replyText = payload.text ?? payload.body ?? "";
          logger.info(`Agent reply: ${replyText.slice(0, 50)}...`);
          
          // 发送回复回 Hermes
          if (wsClient && isConnected && replyText.trim()) {
            const replyMsg = {
              type: "message",
              text: replyText,
              sessionId,
              userId: "openclaw-agent",
              userName: "OpenClaw Agent",
              metadata: { replyTo: msg.messageId },
              timestamp: Date.now()
            };
            wsClient.send(JSON.stringify(replyMsg));
            logger.info(`Sent agent reply to Hermes: ${JSON.stringify(replyMsg).slice(0, 80)}...`);
          }
        },
        onError: (err: Error, info: any) => {
          logger.error(`Reply error: ${err.message}`);
        },
      },
      replyOptions: {},
    });
    
  } catch (err: any) {
    logger.error(`Agent dispatch failed: ${err.message}`);
    
    // 发送错误回复
    if (wsClient && isConnected) {
      const errorMsg = {
        type: "error",
        text: `Error: ${err.message}`,
        sessionId,
        timestamp: Date.now()
      };
      wsClient.send(JSON.stringify(errorMsg));
    }
  }
}

/**
 * WebSocket 客户端连接到 Hermes Gateway
 */
function connectToHermes(
  config: HermesConfig,
  logger: { info: (msg: string) => void; error: (msg: string) => void; warn: (msg: string) => void }
) {
  if (!config.ws_url || !config.token) {
    logger.warn("Hermes ws_url or token not configured, skipping connection");
    return;
  }

  const url = `${config.ws_url}?token=${config.token}`;
  
  logger.info(`Connecting to Hermes Gateway: ${config.ws_url}`);

  try {
    wsClient = new WebSocket(url);

    wsClient.on("open", () => {
      isConnected = true;
      logger.info("Connected to Hermes Gateway ws_server");
      
      const greeting = {
        type: "greeting",
        text: "OpenClaw Hermes Channel Plugin ready! 🎉",
        sessionId: "hermes-plugin",
        userId: "openclaw",
        userName: "OpenClaw Hermes Plugin",
        timestamp: Date.now()
      };
      wsClient?.send(JSON.stringify(greeting));
      logger.info("Sent greeting to Hermes Gateway");
    });

    wsClient.on("message", (data: WebSocket.Data) => {
      try {
        const msg = JSON.parse(data.toString());
        logger.info(`Received from Hermes: ${JSON.stringify(msg).slice(0, 100)}`);

        // 防循环：忽略 Hermes agent 的回复消息（避免双向对话死循环）
        if (msg.from === "hermes-agent" || msg.userId === "openclaw-agent" || msg.userId === "openclaw") {
          logger.info("Skipping Hermes agent reply (loop prevention)");
          return;
        }

        // 处理 Hermes 发来的消息 - 触发 agent session
        if (msg.type === "message" && msg.text) {
          handleHermesIncomingMessage(msg, logger);
        }
        // 如果 response 有实质内容且不是简单的确认，也可以触发 agent
        else if (msg.type === "response" && msg.text && msg.text.length > 2 && msg.sessionId?.startsWith("hermes-")) {
          handleHermesIncomingMessage(msg, logger);
        }
      } catch (e) {
        logger.warn(`Non-JSON message: ${data.toString().slice(0, 50)}`);
      }
    });

    wsClient.on("close", (code: number, reason: string) => {
      isConnected = false;
      logger.warn(`WebSocket closed: code=${code}, reason=${reason}`);
      if (!reconnectTimer) {
        reconnectTimer = setTimeout(() => {
          reconnectTimer = null;
          connectToHermes(config, logger);
        }, 5000);
      }
    });

    wsClient.on("error", (err: Error) => {
      logger.error(`WebSocket error: ${err.message}`);
    });

  } catch (err: any) {
    logger.error(`Connect failed: ${err.message}`);
  }
}

/**
 * Plugin entry point
 */
export default {
  id: "hermes",
  name: "Hermes Channel Plugin",
  description: "WebSocket channel connecting to Hermes Gateway",

  configSchema: {
    type: "object",
    properties: {
      enabled: { type: "boolean", default: true },
      ws_url: { type: "string", description: "WebSocket URL for Hermes Gateway ws_server" },
      token: { type: "string", description: "Auth token for Hermes Gateway" },
    },
    additionalProperties: false,
  },

  register(api: any) {
    const logger = api.logger;
    runtime = api.runtime;

    const pluginConfig = api.pluginConfig as HermesConfig | undefined;
    const config: HermesConfig = {
      ...DEFAULT_CONFIG,
      ...(pluginConfig || {}),
    };

    logger.info("Registering Hermes channel plugin");
    logger.info(`Config: ws_url=${config.ws_url}, token=${config.token ? 'configured' : 'not set'}`);

    if (config.enabled) {
      connectToHermes(config, logger);
    }

    // Register Gateway method for outbound messages
    api.registerGatewayMethod("hermes.message", (opts: any) => {
      const { params, respond } = opts;
      const text = params.text as string;

      if (!text) {
        respond(false, undefined, { code: "invalid_params", message: "Missing text" });
        return;
      }

      if (wsClient && isConnected) {
        const msg = {
          type: "message",
          text,
          sessionId: HERMES_SESSION_KEY,
          userId: "openclaw",
          userName: "OpenClaw",
          timestamp: Date.now()
        };
        wsClient.send(JSON.stringify(msg));
        respond(true, { delivered: true });
      } else {
        respond(false, undefined, { code: "not_connected", message: "WebSocket not connected" });
      }
    }, { scope: "operator.write" });

    logger.info("Hermes plugin registered successfully");
  },
};