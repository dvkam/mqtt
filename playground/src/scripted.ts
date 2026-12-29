import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';
import type { ByteInbound, ByteTransport, ReadonlyBytes } from 'durable-mqtt/portable';

/** Whether an MQTT topic filter matches a topic name. A filter that starts with a wildcard matches no `$` topic. */
export function matches(filter: string, topic: string): boolean {
  const filterLevels = filter.split('/');
  const topicLevels = topic.split('/');
  if (topic.startsWith('$') && (filterLevels[0] === '#' || filterLevels[0] === '+')) return false;
  for (let index = 0; index < filterLevels.length; index++) {
    const level = filterLevels[index];
    if (level === '#') return true;
    if (index >= topicLevels.length) return false;
    if (level !== '+' && level !== topicLevels[index]) return false;
  }
  return filterLevels.length === topicLevels.length;
}

/** A broker in the page, and the way to end its open connection. */
export interface ScriptedBroker {
  readonly transport: ByteTransport;
  /** Ends the open connection as a peer close would. Returns false when no connection is open. */
  drop(): boolean;
}

/** The properties that a broker sends on unchanged (MQTT 5 section 3.3.2.3). */
interface Forwarded {
  readonly payloadFormatIndicator?: 0 | 1;
  readonly contentType?: string;
  readonly responseTopic?: string;
  readonly correlationData?: ReadonlyBytes;
  readonly userProperties?: readonly (readonly [string, string])[];
}

function forwarded(packet: Forwarded): Forwarded {
  const { payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties } = packet;
  return {
    ...(payloadFormatIndicator === undefined ? {} : { payloadFormatIndicator }),
    ...(contentType === undefined ? {} : { contentType }),
    ...(responseTopic === undefined ? {} : { responseTopic }),
    // The bytes belong to the write that brought them, and the message can wait or stay retained.
    ...(correlationData === undefined ? {} : { correlationData: correlationData.slice() }),
    ...(userProperties === undefined ? {} : { userProperties }),
  };
}

interface ApplicationMessage {
  readonly topic: string;
  readonly payload: ReadonlyBytes;
  readonly qos: 0 | 1 | 2;
  readonly retain: boolean;
  /** The Client Identifier of the publisher, which No Local compares. */
  readonly from: string;
  readonly properties: Forwarded;
}

interface Subscription {
  readonly granted: 0 | 1 | 2;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly identifier: number | undefined;
}

/**
 * A broker that runs in the page and serves one connection at a time. It accepts CONNECT, grants ordinary subscriptions with
 * their options and Subscription Identifiers, acknowledges PUBLISH at QoS 1 and 2, answers PINGREQ and sends each PUBLISH to
 * the subscriptions it matches, with the properties that a broker forwards. It sends no more unacknowledged messages than the client's Receive Maximum allows.
 *
 * It keeps the last retained message of each topic until the page closes, sends it to a new subscription with the retain
 * flag set, and removes it for a retained message with an empty payload. It publishes the Will at once when a connection
 * ends without a DISCONNECT of reason 0x00, and it ignores the Will Delay Interval. Each connection starts with no
 * subscriptions, as a clean session does, so only a retained Will reaches a later subscription.
 *
 * At QoS 1 and 2 it refuses the topic `playground/refused` with reason 0x87, so the page can show a refusal. It never
 * acknowledges `playground/unacknowledged`, so a drop leaves that publication uncertain.
 */
export function scriptedBroker(): ScriptedBroker {
  let end: (() => void) | undefined;
  const retained = new Map<string, ApplicationMessage>();
  const transport: ByteTransport = {
    name: 'Scripted broker',
    supportsSharedSubscriptions: false,
    async open(inbound: ByteInbound) {
      let closed = false;
      let echoAuthentication = false;
      let clientId = '';
      let receiveMaximum = 65_535;
      /** The deliveries in flight, by Packet Identifier, with the packet that each one waits for. */
      const inFlight = new Map<number, 'puback' | 'pubrec' | 'pubcomp'>();
      /** The QoS 2 messages from the client that wait for its PUBREL. */
      const received = new Set<number>();
      const pending: (() => void)[] = [];
      const decoder = new PacketDecoder();
      const subscriptions = new Map<string, Subscription>();
      let will: ApplicationMessage | undefined;
      let nextId = 1;
      const send = (bytes: ReadonlyBytes): void => {
        // A socket delivers a reply after the write that caused it has returned.
        queueMicrotask(() => {
          if (!closed) inbound.bytes(bytes);
        });
      };
      const takeId = (): number => {
        while (inFlight.has(nextId)) nextId = nextId === 65_535 ? 1 : nextId + 1;
        const taken = nextId;
        nextId = nextId === 65_535 ? 1 : nextId + 1;
        return taken;
      };
      const deliver = (message: ApplicationMessage, subscription: Subscription, stored: boolean): void => {
        const { topic, payload, properties } = message;
        if (subscription.noLocal && message.from === clientId) return;
        const retain = stored || (subscription.retainAsPublished && message.retain);
        const identifiers = subscription.identifier === undefined ? {} : { subscriptionIdentifiers: [subscription.identifier] };
        const qos = message.qos < subscription.granted ? message.qos : subscription.granted;
        if (qos === 0) {
          send(encodePacket({ cmd: 'publish', topic, payload, retain, ...properties, ...identifiers }));
          return;
        }
        const publish = (): void => {
          const messageId = takeId();
          inFlight.set(messageId, qos === 1 ? 'puback' : 'pubrec');
          send(encodePacket({ cmd: 'publish', topic, payload, qos, messageId, retain, ...properties, ...identifiers }));
        };
        if (inFlight.size < receiveMaximum) publish();
        else pending.push(publish);
      };
      const finish = (messageId: number): void => {
        inFlight.delete(messageId);
        pending.shift()?.();
      };
      const accept = (message: ApplicationMessage): void => {
        if (message.retain) {
          if (message.payload.byteLength === 0) retained.delete(message.topic);
          else retained.set(message.topic, { ...message, payload: message.payload.slice() });
        }
        for (const [filter, subscription] of subscriptions)
          if (matches(filter, message.topic)) deliver(message, subscription, false);
      };
      const release = (): void => {
        closed = true;
        pending.length = 0;
        subscriptions.clear();
        if (will !== undefined) accept(will);
        will = undefined;
      };
      const current = (): void => {
        if (closed) return;
        if (end === current) end = undefined;
        release();
        inbound.end();
      };
      end = current;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          if (closed) throw new Error('The scripted connection is closed.');
          for (const packet of decoder.push(bytes)) {
            switch (packet.cmd) {
              case 'auth':
                if (echoAuthentication && packet.reasonCode === 0x19 && packet.authenticationMethod === 'playground-echo') {
                  send(encodePacket({ ...packet, reasonCode: 0 }));
                  break;
                }
                send(encodePacket({ cmd: 'disconnect', reasonCode: 0x82 }));
                queueMicrotask(current);
                return Promise.resolve();
              case 'connect':
                echoAuthentication = packet.authenticationMethod === 'playground-echo';
                if (packet.authenticationMethod !== undefined && !echoAuthentication) {
                  send(encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0x8c }));
                  queueMicrotask(current);
                  return Promise.resolve();
                }
                clientId = packet.clientId === '' ? 'scripted-client' : packet.clientId;
                receiveMaximum = packet.receiveMaximum ?? 65_535;
                if (packet.will !== undefined) {
                  const { topic, payload, qos = 0, retain = false } = packet.will;
                  will = { topic, payload: payload.slice(), qos, retain, from: clientId, properties: forwarded(packet.will) };
                }
                send(
                  encodePacket({
                    cmd: 'connack',
                    sessionPresent: false,
                    reasonCode: 0,
                    ...(echoAuthentication
                      ? { authenticationMethod: packet.authenticationMethod, authenticationData: packet.authenticationData }
                      : {}),
                    receiveMaximum: 16,
                    sharedSubscriptionAvailable: false,
                    ...(packet.clientId === '' ? { assignedClientIdentifier: clientId } : {}),
                  }),
                );
                break;
              case 'subscribe': {
                const { qos: granted = 0, noLocal = false, retainAsPublished = false, retainHandling = 0 } = packet;
                const subscription = { granted, noLocal, retainAsPublished, identifier: packet.subscriptionIdentifier };
                send(encodePacket({ cmd: 'suback', messageId: packet.messageId, granted: packet.topics.map(() => granted) }));
                for (const filter of packet.topics) {
                  const wantsRetained = retainHandling === 0 || (retainHandling === 1 && !subscriptions.has(filter));
                  subscriptions.set(filter, subscription);
                  if (!wantsRetained) continue;
                  for (const message of retained.values()) if (matches(filter, message.topic)) deliver(message, subscription, true);
                }
                break;
              }
              case 'unsubscribe':
                for (const filter of packet.topics) subscriptions.delete(filter);
                send(encodePacket({ cmd: 'unsuback', messageId: packet.messageId, granted: packet.topics.map(() => 0) }));
                break;
              case 'pingreq':
                send(encodePacket({ cmd: 'pingresp' }));
                break;
              case 'publish': {
                const { topic, payload, retain = false } = packet;
                const properties = forwarded(packet);
                const refused = topic === 'playground/refused';
                if (packet.qos === 1 || packet.qos === 2) {
                  const { qos, messageId } = packet;
                  if (topic === 'playground/unacknowledged') break;
                  const matched = subscriptions
                    .entries()
                    .some(
                      ([filter, subscription]: readonly [string, Subscription]) => !subscription.noLocal && matches(filter, topic),
                    );
                  const reasonCode = refused ? 0x87 : matched ? 0 : 0x10;
                  send(encodePacket({ cmd: qos === 1 ? 'puback' : 'pubrec', messageId, reasonCode }));
                  // A QoS 2 PUBLISH with a known identifier is the same message again.
                  if (refused || (qos === 2 && received.has(messageId))) break;
                  if (qos === 2) received.add(messageId);
                  accept({ topic, payload, qos, retain, from: clientId, properties });
                } else if (!refused) accept({ topic, payload, qos: 0, retain, from: clientId, properties });
                break;
              }
              case 'disconnect':
                if (packet.reasonCode === undefined || packet.reasonCode === 0) will = undefined;
                break;
              case 'pubrel':
                send(
                  encodePacket({
                    cmd: 'pubcomp',
                    messageId: packet.messageId,
                    reasonCode: received.delete(packet.messageId) ? 0 : 0x92,
                  }),
                );
                break;
              case 'puback':
              case 'pubcomp':
                if (inFlight.get(packet.messageId) === packet.cmd) finish(packet.messageId);
                break;
              case 'pubrec':
                if (inFlight.get(packet.messageId) !== 'pubrec') break;
                if (packet.reasonCode >= 0x80) finish(packet.messageId);
                else {
                  inFlight.set(packet.messageId, 'pubcomp');
                  send(encodePacket({ cmd: 'pubrel', messageId: packet.messageId, reasonCode: 0 }));
                }
                break;
              case 'connack':
              case 'suback':
              case 'unsuback':
              case 'pingresp':
                break;
            }
          }
          return Promise.resolve();
        },
        async close() {
          if (end === current) end = undefined;
          release();
          return Promise.resolve();
        },
      });
    },
  };
  return {
    transport,
    drop() {
      if (end === undefined) return false;
      const current = end;
      end = undefined;
      current();
      return true;
    },
  };
}
