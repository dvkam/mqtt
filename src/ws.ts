// The Node WebSocket client. It needs the optional peer dependency `ws`, so it has its own entry: importing `durable-mqtt` alone
// never loads `ws`.
export { createWebSocketClient } from './websocketClient.js';
export type { WebSocketClientOptions, WebSocketCompressionOptions } from './websocketClient.js';
export type { WillOptions } from './will.js';
export type {
  ConnectionInfo,
  PublishResult,
  SubscribeResult,
  MessageHandler,
  ReceivedMessage,
  UnsubscribeResult,
} from './session.js';
