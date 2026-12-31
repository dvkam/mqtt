import { MqttError, isMqttError } from './mqttError.js';
import { recordNativeBudgetFailure } from './nativeWriteBudget.js';
import {
  outboxTime,
  remaining,
  type BoxCommand,
  type BoxCounts,
  type BoxItem,
  type BoxResponse,
  type BoxSender,
  type SenderJournal,
} from './outboxProtocol.js';
import { capturePublication, type OutgoingPublication } from './publication.js';
import { maxMqttPacketBytes, publishSize } from './publicationAdmission.js';
import { utf8Length } from './util/utf8.js';
import type { ReadonlyDeep } from './util/bytes.js';
import { encodePacket, PacketDecoder } from './wireCodec.js';

interface Control {
  readonly counts: () => BoxCounts;
  readonly request: (make: () => BoxCommand) => Promise<BoxResponse>;
  readonly detached: () => void;
  readonly state: (state: 'ready' | 'waiting') => void;
}

function read({ packet, link }: ReadonlyDeep<BoxItem>): OutgoingPublication {
  const decoder = new PacketDecoder({ maxPacketBytes: maxMqttPacketBytes });
  const packets = decoder.push(packet);
  decoder.finish();
  const [publish] = packets;
  if (
    packets.length !== 1 ||
    publish?.cmd !== 'publish' ||
    publish.messageId !== 1 ||
    publish.qos !== 1 ||
    publish.dup === true ||
    (publish.messageExpiryInterval === undefined) !== (link.expiresAt === undefined)
  )
    throw new MqttError('ERR_MQTT_SESSION_STORE', 'Invalid MQTT outbox template');
  const publication = capturePublication(publish.topic, publish.payload, publish, true, maxMqttPacketBytes, maxMqttPacketBytes, 1);
  return { ...publication, outbox: link };
}

type Network = Parameters<BoxSender['activate']>;
export function claimSender(maxInFlight: number, attached: boolean, journal: SenderJournal, control: Control): BoxSender {
  let network: Network | undefined;
  let ready = !attached;
  let stopped = false;
  const inactive = () => stopped;
  let released = false;
  let scheduled = false;
  let selecting = false;
  let again = false;
  const pending = new Set<string>();
  const expired = new Set<string>();
  const submitted = new Set<number>();
  const answered = new Set<number>();
  let tail: Promise<void> | undefined;
  const fail = (error: Readonly<Error>) => {
    if (!released) network?.[3](error);
  };
  function wake(): void {
    if (stopped || !network || !ready || scheduled) return;
    if (selecting) {
      again = true;
      return;
    }
    const { queued, linked } = control.counts();
    if (!queued || pending.size || linked >= maxInFlight) return;
    scheduled = true;
    setImmediate(() => {
      scheduled = false;
      if (stopped || !network) return;
      selecting = true;
      again = false;
      void dispatch(network)
        .catch((cause: unknown) => {
          fail(isMqttError(cause) ? cause : new MqttError('ERR_MQTT_SESSION_STORE', 'MQTT outbox dispatch failed', { cause }));
        })
        .finally(() => {
          selecting = false;
          if (again) wake();
        });
    });
  }

  async function dispatch([connection, pool, outbound]: Readonly<Network>): Promise<void> {
    const { linked, queued } = control.counts();
    if (!queued || pending.size || linked >= maxInFlight) return;
    const { pending: used, pendingBytes } = pool.status;
    const free = pool.limits.maxPendingPublishes - used;
    const credit = connection.receiveMaximum - outbound.activeCount;
    const items = Math.min(64, maxInFlight - linked, Math.max(1, Math.min(free, credit)));
    const bytes = Math.min(4 * 1024 * 1024, Math.max(0, pool.byteLimit - pendingBytes));
    const reply = await control.request(() => ({
      kind: 'pick',
      items,
      bytes,
      packetLimit: pool.packetLimit,
      byteLimit: pool.byteLimit,
      qosOne: connection.maximumQos > 0,
      retainAvailable: connection.retainAvailable,
    }));
    if (stopped || reply.kind !== 'pick') return;
    if (reply.changed) again = true;
    for (const entry of reply.entries) {
      if (inactive()) return;
      const { sequence } = entry.link;
      const publication = read(entry);
      let admission: ReturnType<typeof pool.reserve>;
      try {
        admission = pool.reserve(
          utf8Length(publication.topic),
          publication.payloadBytes,
          publication.propertyBytes,
          1,
          true,
          undefined,
          true,
        );
        while (typeof admission !== 'number') {
          await admission.ready;
          admission = admission.claim();
        }
      } catch (error) {
        if (inactive()) return;
        if (!isMqttError(error, 'ERR_MQTT_CAPACITY')) throw error;
        await control.request(() => ({ kind: 'reject', sequence, reason: 'local-limit' }));
        again = true;
        continue;
      }
      if (inactive()) {
        pool.release(admission);
        return;
      }
      pending.add(sequence);
      void outbound.enqueue(publication, admission).catch((error: unknown) => {
        // An exchange that never obtained an identifier cannot be overtaken by a later link.
        if (!stopped && pending.has(sequence))
          fail(error instanceof Error ? error : new MqttError('ERR_MQTT_CAPACITY', 'No outbox identifier'));
      });
    }
  }

  return {
    maxInFlight,
    ready() {
      if (inactive()) return;
      ready = true;
      control.state('ready');
      wake();
    },
    activate(...options) {
      if (inactive()) return;
      network = options;
      if (ready) control.state('ready');
      wake();
    },
    wake,
    fail,
    stop() {
      stopped = true;
    },
    release() {
      if (released) return;
      released = stopped = true;
      control.detached();
    },
    committed(reply) {
      for (const seq of reply.linked) pending.delete(seq);
      for (const seq of reply.expired) if (pending.delete(seq)) expired.add(seq);
      wake();
    },
    acknowledge(id, resent) {
      if (submitted.delete(id)) return true;
      if (resent) {
        // The broker can still answer the original PUBLISH while its replay waits behind another write.
        answered.add(id);
        return true;
      }
      fail(new MqttError('ERR_MQTT_PROTOCOL', 'PUBACK before MQTT outbox submission'));
      return false;
    },
    wrap(normal, drain, write) {
      return async (packet, wait) => {
        if (packet.cmd !== 'publish' || (packet.qos !== 1 && packet.qos !== 2)) return normal.send(packet, wait);
        const id = packet.messageId;
        if (packet.dup === true && answered.delete(id)) return undefined;
        const publication = journal.recorded(id);
        const link = publication?.outbox;
        if (!link) {
          // A direct exchange recorded after the group must not pass a turn still waiting to submit.
          if (tail) await tail;
          if (released) throw new MqttError('ERR_MQTT_CLOSING', 'MQTT outbox lease ended');
          return normal.send(packet, wait);
        }
        const { sequence } = link;
        const previous = tail;
        const turn = Promise.withResolvers<void>();
        tail = turn.promise;
        // An ordered turn ends on handoff, before either the write promise or the PUBACK settles.
        const finish = () => {
          turn.resolve();
          if (tail === turn.promise) tail = undefined;
        };
        const attempt = {};
        const size = publishSize(Buffer.byteLength(publication.topic), publication.payloadBytes, publication.propertyBytes, 1);
        const submission = { started: false };
        const withdraw = async (reason: 'expired' | 'local-limit', skipped = false): Promise<never> => {
          journal.forget(id, reason, skipped);
          await journal.commit();
          throw recordNativeBudgetFailure(packet, new MqttError('ERR_MQTT_CAPACITY', 'MQTT outbox publication ' + reason));
        };
        const submit = async () => {
          if (released) throw new MqttError('ERR_MQTT_CLOSING', 'MQTT outbox lease ended');
          if (packet.dup === true && answered.delete(id)) return undefined;
          const seconds = remaining(link, outboxTime());
          if (packet.dup !== true && seconds === 0) return withdraw('expired');
          // MQTT 4.4 requires replay. Mosquitto 2.0.22 can keep zero indefinitely, so use the shortest positive interval.
          const bytes = encodePacket({ ...packet, messageExpiryInterval: seconds === 0 ? 1 : seconds });
          submission.started = true;
          submitted.add(id);
          const sent = write(bytes);
          finish();
          return sent;
        };
        try {
          if (previous) await previous;
          if (released) throw new MqttError('ERR_MQTT_CLOSING', 'MQTT outbox lease ended');
          if (expired.delete(sequence)) return await withdraw('expired', true);
          if (drain.ready(size)) await submit();
          else await drain.defer(size, attempt, submit);
          return undefined;
        } catch (error) {
          if (packet.dup === true && answered.delete(id)) return undefined;
          if (!submission.started && isMqttError(error, 'ERR_MQTT_CAPACITY') && journal.recorded(id)) {
            if (packet.dup === true) throw recordNativeBudgetFailure(packet, error);
            return await withdraw('local-limit');
          }
          throw error;
        } finally {
          finish();
        }
      };
    },
  };
}
