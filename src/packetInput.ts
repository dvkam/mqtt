import type { BytePlatform, FramerFactoryOptions } from './bytePlatform.js';
import { inboundPacketListener } from './inboundPackets.js';
import { validateInboundTopic } from './inboundTopic.js';
import { createInboundTopicResolver } from './inboundTopicAliases.js';
import type { PacketFramer } from './packetFramer.js';
import type { PacketTransport } from './portable.js';
import { endingFailure, PacketLimitError } from './mqttError.js';
import { ProtocolInputError } from './protocolInputError.js';
import type { ReadonlyBytes } from './util/bytes.js';

type Listen<Bytes extends Uint8Array> = PacketTransport<Bytes>['listen'];
type PacketSink<Bytes extends Uint8Array> = Parameters<Listen<Bytes>>[0];
type FailureSink<Bytes extends Uint8Array> = Parameters<Listen<Bytes>>[1];
type ProtocolErrorSink<Bytes extends Uint8Array> = Parameters<Listen<Bytes>>[2];
type Registration<Bytes extends Uint8Array> = Readonly<{
  received: ReturnType<typeof inboundPacketListener>;
  failed: FailureSink<Bytes>;
  protocolError: ProtocolErrorSink<Bytes>;
}>;
type Termination = Readonly<{ owner: 'input'; kind: 'error' | 'abort' | 'remote'; reason: Error } | { owner: 'core' }>;

/**
 * Frames inbound bytes for one connection and owns its first terminal cause. The platform supplies the framer and the
 * payload type, so the same input serves Node and the browser.
 */
export class PacketInput<Bytes extends Uint8Array> {
  private readonly decoder: PacketFramer;
  private readonly toBytes: BytePlatform<Bytes>['bytes'];
  private readonly clearTopicAliases: (() => void) | undefined;
  private registration: Registration<Bytes> | undefined;
  private registered = false;
  private terminal: Termination | undefined;
  private readonly packetLimitAnnounced: boolean;

  constructor(maxPacketBytes: number | undefined, platform: BytePlatform<Bytes>, topicAliasMaximum = 0) {
    this.toBytes = platform.bytes;
    this.packetLimitAnnounced = maxPacketBytes !== undefined;
    const aliases = topicAliasMaximum === 0 ? undefined : createInboundTopicResolver(topicAliasMaximum);
    this.clearTopicAliases = aliases?.clear;
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The receiver of `packet` becomes its owner and delivers it to the application, which may write its fields (`PacketTopicIsWritable` in test/types/mutable-contracts.ts). A read-only parameter type would be false.
    const receive: FramerFactoryOptions['onPacket'] = (packet) => {
      if (packet.cmd === 'publish') validateInboundTopic(packet.topic, packet.topicAlias !== undefined);
      this.registration?.received(packet);
    };
    this.decoder = platform.framer({
      maxPacketBytes,
      onPacket: aliases === undefined ? receive : this.receiveWithTopicAliases(aliases.resolve),
    });
  }

  private receiveWithTopicAliases(
    resolveTopic: ReturnType<typeof createInboundTopicResolver>['resolve'],
  ): FramerFactoryOptions['onPacket'] {
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The decoded packet needs a writable topic for alias resolution and the receiver owns its bytes. A read-only parameter would require copying the bytes before delivery.
    return (packet) => {
      const registration = this.registration;
      if (packet.cmd === 'publish') {
        if (registration === undefined) validateInboundTopic(packet.topic, packet.topicAlias !== undefined);
        else packet.topic = resolveTopic(packet.topic, packet.topicAlias);
      }
      registration?.received(packet);
    };
  }

  get reason(): Error | undefined {
    return this.terminal?.owner === 'input' ? this.terminal.reason : undefined;
  }

  get maxPacketBytes(): number {
    return this.decoder.maxPacketBytes;
  }

  listen(onPacket: PacketSink<Bytes>, onClose: FailureSink<Bytes>, protocolError?: ProtocolErrorSink<Bytes>): () => void {
    if (this.registered) throw new Error('MQTT packet input already registered');
    if (this.terminal?.owner === 'core') throw new Error('MQTT packet input has retired');
    this.registered = true;
    const registration: Registration<Bytes> = {
      received: inboundPacketListener(onPacket, this.toBytes),
      failed: onClose,
      protocolError,
    };
    this.registration = registration;
    if (this.terminal?.owner === 'input') registration.failed(this.terminal.reason);
    return () => {
      if (this.registration !== registration) return;
      this.detachCore();
    };
  }

  push(bytes: ReadonlyBytes): Error | undefined {
    if (this.terminal) return this.reason;
    try {
      this.decoder.push(bytes);
      return this.reason;
    } catch (reason) {
      const protocolError = this.registration?.protocolError;
      // Only a broker that knows the packet limit broke a rule by exceeding it.
      const notifiable = reason instanceof ProtocolInputError || (this.packetLimitAnnounced && reason instanceof PacketLimitError);
      if (notifiable && protocolError) {
        this.detachCore();
        protocolError(reason);
        return undefined;
      }
      return this.retire(
        'error',
        reason instanceof Error ? endingFailure(reason) : new Error('MQTT input failed', { cause: reason }),
      );
    }
  }

  retire(kind: 'error' | 'abort', reason: Readonly<Error>): Error | undefined {
    if (this.terminal) return this.reason;
    this.terminal = { owner: 'input', kind, reason };
    this.clearTopicAliases?.();
    this.decoder.stop(reason);
    this.notify();
    return reason;
  }

  remoteEnd(reason: Readonly<Error>): Error | undefined {
    if (this.terminal) return this.reason;
    let selected = reason;
    try {
      this.decoder.finish();
    } catch (failure) {
      selected = failure instanceof Error ? failure : new Error('MQTT input completion failed', { cause: failure });
    }
    this.terminal = { owner: 'input', kind: 'remote', reason: selected };
    this.clearTopicAliases?.();
    this.notify();
    return selected;
  }

  detachCore(): void {
    this.registration = undefined;
    if (this.terminal) return;
    this.terminal = { owner: 'core' };
    this.clearTopicAliases?.();
    this.decoder.stop(new Error('MQTT packet decoder detached from core'));
  }

  private notify(): void {
    if (this.terminal?.owner === 'input') this.registration?.failed(this.terminal.reason);
  }
}
