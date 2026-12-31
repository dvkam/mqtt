/*
 * Copyright (c) 2015-2015 MQTT.js contributors.
 * Copyright (c) 2011-2014 Adam Rudd.
 *
 * See LICENSE for more information
 */

import type { ByteTransport } from './byteTransport.js';
import { nodePlatform } from './nodePlatform.js';
import type { ClientFactory } from './session.js';
import { createByteClient, type ByteClientOptions } from './transportCore.js';

export { createTcpClient } from './tcpClient.js';
export type { TcpClientOptions, TcpTlsOptions } from './tcpClient.js';
export type { ByteInbound, ByteTransport, ByteWriter, OpenContext } from './byteTransport.js';
export { withJoinedWrites } from './withJoinedWrites.js';
export { subscribeMany } from './subscribeMany.js';
export type { ReadonlyBytes } from './util/bytes.js';
export type { ByteClientOptions, SessionOptions } from './transportCore.js';
export { createSessionState } from './sessionState.js';
export type { SessionState } from './sessionState.js';
export type {
  ClientFactory,
  ClientSession,
  ConnectionInfo,
  DisconnectOptions,
  PublishOptions,
  PublishResult,
  QosOneMessage,
  QosTwoMessage,
  SessionEnd,
  SessionEndObserver,
  SessionStatus,
  SubscribeOptions,
  SubscribeOutcome,
  SubscribeResult,
  MessageHandler,
  ReceivedMessage,
  UncertainPublication,
  DroppedPublication,
  UnsubscribeResult,
} from './session.js';
export { createReconnectingClient } from './reconnect.js';
export type {
  Reconnectable,
  ReconnectEvent,
  ReconnectFailure,
  ReconnectingClient,
  ReconnectOptions,
  ReconnectStatus,
  SubscriptionIntent,
  SubscriptionRestore,
} from './reconnect.js';
export type { NodeMessage } from './nodeMessage.js';
export type { MessageProperties } from './messageProperties.js';
export type { UserProperty } from './codec.js';
export type { WillOptions } from './will.js';
export type { PublicationTag, PublishProperties } from './publication.js';
export type { ClientDiagnostic, DiagnosticObserver } from './diagnostics.js';
export { MqttError, isMqttError } from './mqttError.js';
export type { MqttErrorCode, MqttErrorDetails } from './mqttError.js';

/** Create a one-shot MQTT client with Buffer payloads over a custom transport. */
export function createTransportClient(
  transport: Readonly<ByteTransport>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The only type the rule accepts here is `ReadonlyDeep<ByteClientOptions<Buffer>>`, and `ReadonlyDeep` is not exported. A consumer who reads the declaration of `createTransportClient`, or types a variable for its options, would meet a type they cannot import and would have to copy its definition.
  options: Readonly<ByteClientOptions<Buffer>>,
): ClientFactory<Buffer> {
  return createByteClient(transport, options, nodePlatform);
}
