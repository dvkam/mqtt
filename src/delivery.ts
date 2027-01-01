import type { AcknowledgedMessage } from './portable.js';
import { bindDelivery, type DeliveryOrder, type DeliveryPolicy, type DeliveryHost, type WriteReply } from './deliveryBinding.js';
import { FifoQueue } from './fifoQueue.js';
import { MqttError } from './mqttError.js';

export { batch } from './batch.js';
export type { BatchHandler, BatchOptions } from './batch.js';
export { limitFailures } from './limitFailures.js';
export type { FailureLimitOptions } from './limitFailures.js';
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
  // Undefined waits for an outcome. Null means disconnect abandoned the delivery without an answer.
  write: WriteReply | number | null | undefined;
  readonly repeat: number | undefined;
}

function order<Bytes extends Uint8Array>(limit: number, host: DeliveryHost<Bytes>): DeliveryOrder<Bytes> {
  // Reserve the reply before any user code runs. Only work waiting for a handler keeps its message here.
  // The writer keeps the reply until its write settles, even if a later handler fills its own reply first.
  const waiting = new FifoQueue<(discard: boolean) => void>();
  const replies = new FifoQueue<Reply>();
  const repeats = new Map<number, Reply>();
  let head: Reply | undefined;
  let running = 0;
  let pumping = false;
  let active = false;
  let retired = false;

  function pump(): void {
    // A handler that returns no promise finishes inside `start`, and its place goes to this loop.
    if (pumping) return;
    pumping = true;
    while (active && running < limit) {
      const start = waiting.shift();
      if (!start) break;
      running += 1;
      start(false);
    }
    pumping = false;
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
          const earlier = host.acknowledgments.written();
          if (earlier !== undefined) await earlier;
          // The PUBREL can arrive during the wait, and the session can end.
          if (repeats.get(repeat) === head) {
            repeats.delete(repeat);
            await host.answer({ cmd: 'pubrec', messageId: repeat, reasonCode: 0 });
          }
        } else {
          if (write === undefined) return;
          // The client writes the PUBACKs together and in order, so none has to wait here for the one before.
          if (typeof write === 'number') host.acknowledgments.add(write);
          else if (write !== null) {
            const earlier = host.acknowledgments.written();
            // A slow write must not extend the crash window of a finished QoS 2 delivery, so its commit starts now.
            if (earlier !== undefined) await Promise.all([earlier, host.commitStep('inbound-publish')]);
            // The session can end during the wait, and nothing follows its DISCONNECT.
            if (retired) return;
            await host.operations.run(write, 'inbound-publish');
          }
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
    const reply: Reply = { write: undefined, repeat: undefined };
    append(reply);
    waiting.push((discard) => {
      if (discard) {
        reply.write = null;
        if (head === reply) void drain();
        return;
      }
      host.deliver(packet, (write, durable) => {
        if (retired) return;
        running -= 1;
        // A slow predecessor must not extend the crash window of a finished QoS 2 delivery. Start its
        // commit now. At the head `drain` or the ordinary durable writer already does this before sending PUBREC.
        if (durable === true && head !== reply) {
          void host.commitStep('inbound-publish').then(
            () => {
              reply.write = write ?? null;
              if (head === reply) void drain();
            },
            (reason: unknown) => {
              host.failInbound(reason);
            },
          );
        } else {
          reply.write = write ?? null;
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
    get queued() {
      return waiting.size;
    },
    activate() {
      active = true;
      pump();
    },
    schedule,
    repeat(messageId) {
      // A repeated PUBLISH after PUBREC must not pass an earlier pending reply. One more PUBREC covers
      // all copies until submission. PUBREL can end the exchange and free its identifier in the meantime.
      if (repeats.has(messageId) || retired) return;
      const reply: Reply = { write: undefined, repeat: messageId };
      repeats.set(messageId, reply);
      append(reply);
      if (head === reply) void drain();
    },
    release(messageId) {
      repeats.delete(messageId);
    },
    close() {
      // Only abandoned deliveries can be skipped. An earlier running handler still holds its place
      // ahead of a resumed QoS 2 delivery that needs an answer during the drain.
      for (let discard = waiting.shift(); discard; discard = waiting.shift()) discard(true);
    },
    retire,
  };
}
