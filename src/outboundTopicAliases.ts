import { MqttError } from './mqttError.js';
import { utf8Length } from './util/utf8.js';

export function resolveOutboundTopicAliasMaximum(value: unknown): number {
  if (value === undefined) return 0;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT outboundTopicAliasMaximum must be an integer from 0 to 65535');
  return value;
}

/**
 * The outbound Topic Aliases of one connection. Free aliases go to topics of at least 7 UTF-8 bytes on the first publish
 * and to topics of 4 to 6 bytes on the second. When every alias is taken, a topic that the table remembers from an
 * earlier publish takes the alias that was used least recently.
 */
export class OutboundTopicAliases {
  // In order of use, so that the first entry was used least recently.
  private readonly bindings = new Map<string, number>();
  // Topics that waited for an alias, oldest first.
  private readonly candidates = new Set<string>();
  private readonly maximum: number;
  private readonly candidateLimit: number;
  private next = 1;
  private mruTopic: string | undefined;

  constructor(maximum: number) {
    this.maximum = maximum;
    this.candidateLimit = Math.min(maximum * 4, 256);
  }

  lookup(topic: string): number | undefined {
    const id = this.bindings.get(topic);
    if (id !== undefined && topic !== this.mruTopic) {
      this.bindings.delete(topic);
      this.bindings.set(topic, id);
      this.mruTopic = topic;
    }
    return id;
  }

  /** The alias of `topic`, without counting a use. */
  boundTo(topic: string): number | undefined {
    return this.bindings.get(topic);
  }

  /** The alias that `topic` would take now, or 0 when it takes none. */
  nextBindingId(topic: string, topicBytes?: number): number {
    const length = topicBytes ?? utf8Length(topic, 7);
    // A Topic Alias property takes 3 bytes, so topics of 3 bytes or fewer never save bytes.
    if (length < 4) return 0;
    const free = this.next <= this.maximum;
    if (this.candidates.has(topic) || (free && length >= 7)) return free ? this.next : (this.bindings.values().next().value ?? 0);
    if (this.candidates.size >= this.candidateLimit) this.candidates.delete(this.candidates.values().next().value ?? topic);
    this.candidates.add(topic);
    return 0;
  }

  /** Bind `topic` to `id` from `nextBindingId`. */
  commitBinding(topic: string, id: number): void {
    this.candidates.delete(topic);
    if (this.next === id) this.next++;
    else
      for (const [key, value] of this.bindings)
        if (value === id) {
          this.bindings.delete(key);
          break;
        }
    this.bindings.set(topic, id);
    this.mruTopic = topic;
  }
}
