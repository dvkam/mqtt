import { MqttError } from './mqttError.js';
import type { ReadonlyDeep } from './util/bytes.js';
import { utf8Length } from './util/utf8.js';
import { aliasPublishFrame, encodeFrame, encodePublishWithBoundAlias, type WirePacket } from './wireCodec.js';

type Publish = ReadonlyDeep<Extract<WirePacket, { cmd: 'publish' }>>;
type Binding = { readonly id: number; pending: Publish | undefined };

export function resolveOutboundTopicAliasMaximum(value: unknown): number {
  if (value === undefined) return 0;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT outboundTopicAliasMaximum must be an integer from 0 to 65535');
  return value;
}

export class OutboundTopicAliases {
  private readonly bindings = new Map<string, Binding>();
  private readonly recycled: number[] = [];
  private readonly maximum: number;
  private readonly maximumPacketSize: number | undefined;
  private next = 1;

  constructor(maximum: number, maximumPacketSize: number | undefined) {
    this.maximum = maximum;
    this.maximumPacketSize = maximumPacketSize;
  }

  encode(packet: Publish): Uint8Array<ArrayBuffer> {
    const binding = this.bindings.get(packet.topic);
    if (binding !== undefined) {
      if (binding.pending === undefined) return encodePublishWithBoundAlias(packet, binding.id);
      return encodeFrame(packet, false);
    }
    const id = this.recycled.at(-1) ?? this.next;
    const original = encodeFrame(packet, false);
    if (id > this.maximum || utf8Length(packet.topic, 8) < 8) return original;
    const frame = aliasPublishFrame(original, id, false, this.maximumPacketSize);
    if (frame === undefined) return original;
    if (this.recycled.length === 0) this.next++;
    else this.recycled.pop();
    this.bindings.set(packet.topic, { id, pending: packet });
    return frame;
  }

  fallbackAfterRefusal(packet: Publish): Uint8Array<ArrayBuffer> | undefined {
    const binding = this.bindings.get(packet.topic);
    if (binding === undefined || (binding.pending !== undefined && binding.pending !== packet)) return undefined;
    if (binding.pending === packet) this.settle(packet, false);
    return encodeFrame(packet, false);
  }

  settle(packet: Publish, written: boolean): void {
    const binding = this.bindings.get(packet.topic);
    // A reentrant write can finish ahead of the write that owns the binding.
    if (binding === undefined || binding.pending !== packet) return;
    if (written) binding.pending = undefined;
    else {
      this.bindings.delete(packet.topic);
      this.recycled.push(binding.id);
    }
  }
}
