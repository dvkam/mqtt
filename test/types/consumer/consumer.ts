import type { ClientFactory, ClientSession, ReconnectingClient } from '../../../dist/index.js';
import type { ClientPacket } from '../../../dist/codec.js';
import { publishTopic } from '../../../.type-fixtures/packet.js';

export const connectWithAliases: ClientPacket = {
  cmd: 'connect',
  clientId: 'consumer',
  topicAliasMaximum: 32,
};

export const topic: string | undefined = publishTopic({
  cmd: 'publish',
  topic: 'test',
  payload: 'hello',
  qos: 0,
  dup: false,
  retain: false,
});

// These properties exist even before the client holds any state.
type RequireTrue<Value extends true> = Value;
export type FactoryStateCanBeUndefined = RequireTrue<
  { sessionState: undefined } extends Pick<ClientFactory, 'sessionState'> ? true : false
>;
export type SessionStateCanBeUndefined = RequireTrue<
  { sessionState: undefined } extends Pick<ClientSession, 'sessionState'> ? true : false
>;
export type ReconnectingStateCanBeUndefined = RequireTrue<
  { sessionState: undefined } extends Pick<ReconnectingClient, 'sessionState'> ? true : false
>;
