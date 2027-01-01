import type { AcknowledgedMessage } from './portable.js';
import type { Acknowledgments } from './acknowledgments.js';
import type { Operations } from './operations.js';
import { MqttError } from './mqttError.js';
import type { SessionEnd } from './session.js';

// A handler can throw the same frozen Error that elsewhere stops another client. Only this session end belongs to it.
export const handlerFailures = new WeakSet<SessionEnd>();

const brand = Symbol();

/** Each connection gets its own work queue, even when several clients share a policy. */
export interface DeliveryPolicy {
  readonly [brand]: true;
}

/** The option that lets several message handlers run at once. */
export interface DeliveryOptions {
  /** Run up to n QoS 1 and QoS 2 message handlers together with parallel(n) from durable-mqtt/delivery. Defaults to one delivery at a time. */
  delivery?: DeliveryPolicy;
}

export type WriteReply = () => Promise<void>;
/**
 * The PUBREC write of a QoS 2 delivery, or the entry for the PUBACK of a QoS 1 delivery. A delivery abandoned during
 * disconnect has no reply on this connection.
 */
export type Ready = (reply?: WriteReply | number, durable?: boolean) => void;

export interface DeliveryHost<Bytes extends Uint8Array> {
  readonly operations: { readonly run: Operations['run'] };
  readonly deliver: (packet: AcknowledgedMessage<Bytes>, ready: Ready) => void;
  readonly commitStep: (owner: 'inbound-publish') => Promise<void>;
  readonly failInbound: (reason: unknown) => void;
  readonly acknowledgments: Pick<Acknowledgments, 'add' | 'written'>;
  readonly answer: (packet: Readonly<{ cmd: 'pubrec'; messageId: number; reasonCode: 0 }>) => Promise<void>;
}

export interface DeliveryOrder<Bytes extends Uint8Array> {
  /** How many deliveries wait for a place. */
  readonly queued: number;
  activate(): void;
  schedule(packet: AcknowledgedMessage<Bytes>): void;
  repeat(messageId: number): void;
  release(messageId: number): void;
  close(): void;
  retire(): void;
}

export type CreateDelivery = <Bytes extends Uint8Array>(host: DeliveryHost<Bytes>) => DeliveryOrder<Bytes>;
const policies = new WeakMap<DeliveryPolicy, (maximum: number) => CreateDelivery | undefined>();

export function bindDelivery(configure: (maximum: number) => CreateDelivery | undefined): DeliveryPolicy {
  const policy = Object.freeze({ [brand]: true } as const);
  policies.set(policy, configure);
  return policy;
}

export function deliveryProvider(value: DeliveryPolicy | undefined, maximum: number): CreateDelivery | undefined {
  if (value === undefined) return undefined;
  const configure = policies.get(value);
  if (!configure) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT delivery policy');
  return configure(maximum);
}
