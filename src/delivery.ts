import type { AcknowledgedMessage } from './portable.js';
import { bindDelivery, type DeliveryOrder, type DeliveryPolicy, type DeliveryHost, type WriteReply } from './deliveryBinding.js';
import { FifoQueue } from './fifoQueue.js';
import { MqttError } from './mqttError.js';

export type { DeliveryOptions, DeliveryPolicy } from './deliveryBinding.js';

/**
 * Start up to concurrency QoS 1 and QoS 2 deliveries at once. Their effects can finish in any order.
 * PUBACK and PUBREC still leave in arrival order. The limit must fit the client's receiveMaximum.
 */
export function parallel(concurrency: number): DeliveryPolicy {
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT concurrency must be an integer from 1 to 65535');
  return bindDelivery((maximum) => {
    if (concurrency > maximum) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT concurrency exceeds receiveMaximum');
    return concurrency === 1 ? undefined : (host) => order(concurrency, host);
  });
}

interface Reply {
  write?: WriteReply;
  readonly repeat?: number;
}

function order<Bytes extends Uint8Array>(limit: number, host: DeliveryHost<Bytes>): DeliveryOrder<Bytes> {
  // Reserve the reply before any user code runs. Only work waiting for a handler keeps its message here.
  // The writer keeps the reply until its write settles, even if a later handler fills its own reply first.
  const waiting = new FifoQueue<() => void>();
  const replies = new FifoQueue<Reply>();
  const repeats = new Map<number, Reply>();
  let head: Reply | undefined;
  let running = 0;
  let active = false;
  let retired = false;

  function pump(): void {
    while (active && running < limit) {
      const start = waiting.shift();
      if (!start) return;
      running += 1;
      start();
    }
  }

  function append(reply: Readonly<Reply>): void {
    if (head) replies.push(reply);
    else head = reply;
  }

  // Only the reply that becomes ready at the head starts the writer. Leave it there during the write
  // so even a reentrant receive only appends. The loop picks up any followers that finished in the meantime.
  async function drain(): Promise<void> {
    try {
      while (head) {
        const { repeat, write } = head;
        if (repeat !== undefined) {
          if (repeats.get(repeat) === head) {
            repeats.delete(repeat);
            await host.answer({ cmd: 'pubrec', messageId: repeat, reasonCode: 0 });
          }
        } else {
          if (!write) return;
          await host.operations.run(write, 'inbound-publish');
        }
        head = replies.shift();
      }
    } catch (reason) {
      retire();
      host.failInbound(reason);
    }
  }

  function schedule(packet: AcknowledgedMessage<Bytes>): void {
    if (retired) return;
    const reply: Reply = {};
    append(reply);
    waiting.push(() => {
      host.deliver(packet, (write, durable) => {
        if (retired) return;
        running -= 1;
        // A slow predecessor must not extend the crash window of a finished QoS 2 delivery. Start its
        // commit now. At the head the ordinary durable writer already does this before sending PUBREC.
        if (durable === true && head !== reply) {
          void host.commitStep('inbound-publish').then(
            () => {
              reply.write = write;
              if (head === reply) void drain();
            },
            (reason: unknown) => {
              host.failInbound(reason);
            },
          );
        } else {
          reply.write = write;
          if (head === reply) void drain();
        }
        pump();
      });
    });
    pump();
  }

  function retire(): void {
    retired = true;
    active = false;
    waiting.clear();
    replies.clear();
    repeats.clear();
    head = undefined;
  }

  return {
    activate() {
      active = true;
      pump();
    },
    schedule,
    repeat(messageId) {
      // A repeated PUBLISH after PUBREC must not pass an earlier pending reply. One more PUBREC covers
      // all copies until submission. PUBREL can end the exchange and free its identifier in the meantime.
      if (repeats.has(messageId) || retired) return;
      const reply: Reply = { repeat: messageId };
      repeats.set(messageId, reply);
      append(reply);
      if (head === reply) void drain();
    },
    release(messageId) {
      repeats.delete(messageId);
    },
    close() {
      // The client stops admitting new work. During the drain it can still need to answer a resumed
      // QoS 2 delivery that an earlier connection handled.
      waiting.clear();
    },
    retire,
  };
}
