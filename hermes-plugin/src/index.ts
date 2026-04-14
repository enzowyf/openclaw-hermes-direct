/**
 * Hermes Plugin for OpenClaw
 *
 * Provides bidirectional communication between OpenClaw and Hermes AI agent
 * via WebSocket connection.
 *
 * Hermes Gateway runs a WebSocket server that this plugin connects to as a client.
 * This enables true bidirectional communication without HTTP fallback.
 *
 * Features:
 * - WebSocket client connection to Hermes Gateway
 * - Gateway method `hermes.message` - Send message to Hermes via Gateway RPC
 * - Tool `hermes_tool` - AI can actively call Hermes for extended capabilities
 * - Automatic reconnection with backoff
 *
 * Configuration (JSON - .openclaw/config.json or OpenClaw config):
 *   {
 *     "hermes": {
 *       "ws_url": "ws://127.0.0.1:9000/ws",
 *       "token": "your-hermes-token",
 *       "reconnect_interval": 5,
 *       "enabled": true
 *     }
 *   }
 *
 * Environment variables:
 *   HERMES_WS_URL    - Hermes WebSocket server URL
 *   HERMES_TOKEN     - Auth token for Hermes
 */

import { definePluginEntry } from 'openclaw/plugin-sdk';
import { z } from 'zod';
import type { OpenClawPluginApi, PluginLogger, OpenClawPluginToolContext } from 'openclaw/plugin-sdk';
import type { AnyAgentTool } from 'openclaw/plugin-sdk';
import WebSocket from 'ws';

// Config schema - matches OpenClaw config.json format
const HermesConfigSchema = z.object({
  enabled: z.boolean().optional().default(true).describe('Enable Hermes integration'),
  ws_url: z.string().optional().describe('Hermes WebSocket server URL'),
  token: z.string().optional().describe('Auth token for Hermes WebSocket connection'),
  reconnect_interval: z.number().int().min(1).max(60).optional().default(5).describe('Reconnect interval in seconds'),
});

// Export for external use
export const configSchema = HermesConfigSchema;
export type HermesConfig = z.infer<typeof HermesConfigSchema>;

// Default config
const DEFAULT_CONFIG: HermesConfig = {
  ws_url: process.env.HERMES_WS_URL || 'ws://127.0.0.1:9000/ws',
  token: process.env.HERMES_TOKEN || '',
  reconnect_interval: 5,
  enabled: true,
};

/**
 * WebSocket client wrapper for Hermes Gateway connection
 */
class HermesWSClient {
  private ws: WebSocket | null = null;
  private config: HermesConfig;
  private logger: PluginLogger;
  private reconnectAttempts: number = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private messageCallbacks: Map<string, { resolve: Function; reject: Function }> = new Map();
  private isConnecting: boolean = false;
  private connectionId: string = '';
  private pendingMessages: Array<{ id: string; payload: object }> = [];

  constructor(config: HermesConfig, logger: PluginLogger) {
    this.config = config;
    this.logger = logger;
  }

  /**
   * Connect to Hermes WebSocket server
   */
  async connect(): Promise<boolean> {
    if (!this.config.ws_url) {
      this.logger.error('Hermes WebSocket URL not configured');
      return false;
    }

    if (this.isConnecting || (this.ws && this.ws.readyState === WebSocket.OPEN)) {
      return true;
    }

    this.isConnecting = true;
    this.logger.info(`Connecting to Hermes WebSocket: ${this.config.ws_url}`);

    try {
      this.ws = new WebSocket(this.config.ws_url);

      this.ws.on('open', () => this._onOpen());
      this.ws.on('message', (data) => this._onMessage(data));
      this.ws.on('error', (error) => this._onError(error));
      this.ws.on('close', (code, reason) => this._onClose(code, reason));

      // Wait for connection (welcome message)
      return new Promise((resolve) => {
        const timeout = setTimeout(() => {
          this.isConnecting = false;
          resolve(false);
        }, 10000);

        this.ws!.once('open', () => {
          clearTimeout(timeout);
          // Wait a bit for welcome message
          setTimeout(() => {
            this.isConnecting = false;
            resolve(true);
          }, 500);
        });

        this.ws!.once('error', () => {
          clearTimeout(timeout);
          this.isConnecting = false;
          resolve(false);
        });
      });
    } catch (error) {
      this.logger.error(`Failed to connect to Hermes: ${error}`);
      this.isConnecting = false;
      return false;
    }
  }

  /**
   * Disconnect from Hermes WebSocket server
   */
  disconnect(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
    this.connectionId = '';
    this.reconnectAttempts = 0;
  }

  /**
   * Send message to Hermes and wait for response
   */
  async sendMessage(payload: Record<string, unknown>): Promise<{ ok: boolean; data?: unknown; error?: string }> {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      // Try to reconnect
      const connected = await this.connect();
      if (!connected) {
        return { ok: false, error: 'Not connected to Hermes' };
      }
    }

    const id = `${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
    const message = { ...payload, id };

    return new Promise((resolve) => {
      // Set timeout
      const timeout = setTimeout(() => {
        this.messageCallbacks.delete(id);
        resolve({ ok: false, error: 'Response timeout' });
      }, 60000); // 60s timeout for AI response

      this.messageCallbacks.set(id, {
        resolve: (data: unknown) => {
          clearTimeout(timeout);
          resolve({ ok: true, data });
        },
        reject: (error: string) => {
          clearTimeout(timeout);
          resolve({ ok: false, error });
        },
      });

      try {
        this.ws!.send(JSON.stringify(message));
        this.logger.info(`Sent message to Hermes (id=${id})`);
      } catch (error) {
        clearTimeout(timeout);
        this.messageCallbacks.delete(id);
        resolve({ ok: false, error: `Send failed: ${error}` });
      }
    });
  }

  /**
   * Handle WebSocket open event
   */
  private _onOpen(): void {
    this.logger.info('Hermes WebSocket connection opened');
    this.reconnectAttempts = 0;

    // Send auth if token configured
    if (this.config.token) {
      this.ws!.send(JSON.stringify({ type: 'auth', token: this.config.token }));
    }

    // Send pending messages
    for (const msg of this.pendingMessages) {
      this.ws!.send(JSON.stringify(msg.payload));
      this.logger.info(`Sent pending message (id=${msg.id})`);
    }
    this.pendingMessages = [];
  }

  /**
   * Handle WebSocket message event
   */
  private _onMessage(data: WebSocket.RawData): void {
    try {
      const message = JSON.parse(data.toString());
      const msgType = message.type;

      if (msgType === 'welcome') {
        this.connectionId = message.connectionId || '';
        this.logger.info(`Hermes welcome received, connectionId=${this.connectionId}`);
        return;
      }

      if (msgType === 'auth_ok') {
        this.logger.info('Hermes authentication successful');
        return;
      }

      if (msgType === 'response' || msgType === 'message') {
        // Check if this is a response to a pending request
        const sessionId = message.sessionId;
        // Find matching callback by sessionId or id
        for (const [id, callback] of this.messageCallbacks.entries()) {
          if (id.includes(sessionId) || sessionId?.includes(id.split('-')[0])) {
            callback.resolve(message);
            this.messageCallbacks.delete(id);
            return;
          }
        }

        // Log unmatched response
        this.logger.info(`Received Hermes response: ${JSON.stringify(message).slice(0, 200)}`);
        return;
      }

      if (msgType === 'error') {
        this.logger.error(`Hermes error: ${message.message}`);
        return;
      }

      if (msgType === 'pong') {
        // Heartbeat response
        return;
      }

      this.logger.debug(`Unknown Hermes message type: ${msgType}`);
    } catch (error) {
      this.logger.error(`Failed to parse Hermes message: ${error}`);
    }
  }

  /**
   * Handle WebSocket error event
   */
  private _onError(error: Error): void {
    this.logger.error(`Hermes WebSocket error: ${error.message}`);
  }

  /**
   * Handle WebSocket close event
   */
  private _onClose(code: number, reason: Buffer): void {
    this.logger.warn(`Hermes WebSocket closed: code=${code}, reason=${reason.toString()}`);
    this.ws = null;
    this.connectionId = '';

    // Reject all pending callbacks
    for (const [id, callback] of this.messageCallbacks.entries()) {
      callback.reject('Connection closed');
    }
    this.messageCallbacks.clear();

    // Schedule reconnect
    if (this.config.enabled && code !== 1000) {
      this._scheduleReconnect();
    }
  }

  /**
   * Schedule reconnect with backoff
   */
  private _scheduleReconnect(): void {
    if (this.reconnectTimer) {
      return;
    }

    const interval = Math.min(
      this.config.reconnect_interval * Math.pow(2, this.reconnectAttempts),
      60
    );
    this.reconnectAttempts++;

    this.logger.info(`Reconnecting to Hermes in ${interval}s (attempt ${this.reconnectAttempts})`);

    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null;
      await this.connect();
    }, interval * 1000);
  }
}

/**
 * Gateway method handler: hermes.message
 */
async function handleHermesMessage(
  opts: {
    params: Record<string, unknown>;
    respond: (ok: boolean, payload?: unknown, error?: { code: string; message: string }) => void;
    context: { runtime: { config?: { hermes?: HermesConfig } } };
  },
  wsClient: HermesWSClient,
  logger: PluginLogger
): Promise<void> {
  const { params, respond } = opts;

  const text = params.text as string;
  const sessionId = params.sessionId as string;
  const userId = params.userId as string;
  const userName = params.userName as string;
  const metadata = params.metadata as Record<string, unknown> | undefined;

  if (!text) {
    respond(false, undefined, { code: 'invalid_params', message: 'Missing required param: text' });
    return;
  }

  logger.info(`Hermes message from session ${sessionId}: ${text.slice(0, 100)}...`);

  // Build message payload
  const payload = {
    type: 'message',
    text,
    sessionId,
    userId,
    userName: userName || userId,
    metadata,
  };

  // Send via WebSocket
  const result = await wsClient.sendMessage(payload);

  if (result.ok) {
    respond(true, { delivered: true, response: result.data });
  } else {
    respond(false, undefined, { code: 'delivery_failed', message: result.error || 'Unknown error' });
  }
}

/**
 * Gateway method handler: hermes.command
 */
async function handleHermesCommand(
  opts: {
    params: Record<string, unknown>;
    respond: (ok: boolean, payload?: unknown, error?: { code: string; message: string }) => void;
  },
  wsClient: HermesWSClient,
  logger: PluginLogger
): Promise<void> {
  const { params, respond } = opts;

  const command = params.command as string;
  const args = params.args as unknown[] || [];

  if (!command) {
    respond(false, undefined, { code: 'invalid_params', message: 'Missing required param: command' });
    return;
  }

  logger.info(`Hermes command: ${command} ${JSON.stringify(args)}`);

  const payload = {
    type: 'command',
    command,
    args,
  };

  const result = await wsClient.sendMessage(payload);

  if (result.ok) {
    respond(true, result.data);
  } else {
    respond(false, undefined, { code: 'command_failed', message: result.error || 'Unknown error' });
  }
}

/**
 * Tool factory: hermes_tool
 */
function createHermesTool(ctx: OpenClawPluginToolContext, wsClient: HermesWSClient, logger: PluginLogger): AnyAgentTool | null {
  if (!wsClient) {
    logger.warn('Hermes tool disabled: WebSocket client not initialized');
    return null;
  }

  const tool: AnyAgentTool = {
    name: 'hermes_tool',
    description: 'Call Hermes AI agent for extended capabilities like web search, file operations, or complex reasoning',
    parameters: {
      type: 'object',
      properties: {
        action: {
          type: 'string',
          description: 'Action to perform: search, read, write, execute, or query',
        },
        query: {
          type: 'string',
          description: 'Query or request text for Hermes',
        },
        context: {
          type: 'object',
          description: 'Additional context for the request',
        },
      },
      required: ['action', 'query'],
    },
    execute: async (toolCallId: string, args: { action: string; query: string; context?: Record<string, unknown> }) => {
      const { action, query, context } = args;

      logger.info(`Hermes tool called: ${action} - ${query.slice(0, 50)}...`);

      const payload = {
        type: 'tool_call',
        action,
        query,
        context,
        sessionId: ctx.sessionId,
        agentId: ctx.agentId,
      };

      const result = await wsClient.sendMessage(payload);

      if (result.ok) {
        return {
          success: true,
          result: result.data,
        };
      } else {
        return {
          success: false,
          error: result.error || 'Failed to reach Hermes',
        };
      }
    },
  };

  return tool;
}

/**
 * Plugin registration
 */
definePluginEntry({
  id: 'hermes',
  name: 'Hermes Integration',
  description: 'Bidirectional communication with Hermes AI agent via WebSocket',
  kind: 'provider',

  configSchema: {
    safeParse: (value: unknown) => {
      const result = HermesConfigSchema.safeParse(value);
      return result;
    },
    validate: (value: unknown) => {
      const result = HermesConfigSchema.safeParse(value);
      if (result.success) {
        return { ok: true, value: result.data };
      }
      return {
        ok: false,
        errors: result.error.issues.map(i => `${i.path.join('.')}: ${i.message}`),
      };
    },
    uiHints: {
      ws_url: {
        label: 'Hermes WebSocket URL',
        help: 'WebSocket URL where Hermes Gateway accepts connections (e.g., ws://127.0.0.1:9000/ws)',
        placeholder: 'ws://127.0.0.1:9000/ws',
      },
      token: {
        label: 'Hermes Auth Token',
        help: 'Auth token for Hermes WebSocket connection',
        sensitive: true,
      },
      reconnect_interval: {
        label: 'Reconnect Interval (seconds)',
        help: 'Interval between reconnection attempts',
        advanced: true,
      },
      enabled: {
        label: 'Enable Hermes Integration',
        help: 'Toggle Hermes integration on/off',
      },
    },
    jsonSchema: {
      type: 'object',
      properties: {
        enabled: { type: 'boolean', default: true, description: 'Enable Hermes integration' },
        ws_url: { type: 'string', default: 'ws://127.0.0.1:9000/ws', description: 'Hermes WebSocket server URL' },
        token: { type: 'string', description: 'Auth token for Hermes WebSocket connection' },
        reconnect_interval: { type: 'integer', minimum: 1, maximum: 60, default: 5, description: 'Reconnect interval in seconds' },
      },
      required: [],
    },
  },

  register: (api: OpenClawPluginApi) => {
    const logger = api.logger;
    const runtime = api.runtime;

    // Get config from runtime or use defaults
    const runtimeConfig = runtime?.config?.hermes as HermesConfig | undefined;
    const config: HermesConfig = {
      ...DEFAULT_CONFIG,
      ...(runtimeConfig || {}),
    };

    logger.info(`Registering Hermes plugin with WebSocket URL: ${config.ws_url}`);

    // Create WebSocket client
    const wsClient = new HermesWSClient(config, logger);

    // Connect on startup
    wsClient.connect().then(connected => {
      if (connected) {
        logger.info('Hermes WebSocket client connected successfully');
      } else {
        logger.warn('Hermes WebSocket client failed to connect, will retry');
      }
    });

    // Register Gateway methods
    api.registerGatewayMethod('hermes.message', async (opts) => {
      await handleHermesMessage(opts as any, wsClient, logger);
    }, { scope: 'operator' });

    api.registerGatewayMethod('hermes.command', async (opts) => {
      await handleHermesCommand(opts as any, wsClient, logger);
    }, { scope: 'operator.admin' });

    // Register Tool
    api.registerTool((ctx: OpenClawPluginToolContext) => {
      return createHermesTool(ctx, wsClient, logger);
    }, { name: 'hermes_tool' });

    logger.info('Hermes plugin registered successfully');
  },
});

// Export types and utilities
export { HermesConfigSchema, HermesWSClient };
export type { HermesConfig };