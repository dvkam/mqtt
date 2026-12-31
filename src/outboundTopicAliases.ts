import { MqttError } from './mqttError.js';
import { utf8Length } from './util/utf8.js';

export function resolveOutboundTopicAliasMaximum(value: unknown): number {
  if (value === undefined) return 0;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT outboundTopicAliasMaximum must be an integer from 0 to 65535');
  return value;
}

/**
 * Connection-local outbound Topic Alias table with 2-hit LRU eviction.
 * Free slots 1..maximum fill first (eagerly for topics of at least 7 UTF-8 bytes and on 2nd sight for 4 to 6 bytes).
 * Once full, a topic must appear in the bounded candidate set before evicting the least recently used binding.
 */
export class OutboundTopicAliases {
  private readonly bindings = new Map<string, number>();
  private readonly candidates = new Set<string>();
  private readonly recycled: number[] = [];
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

  nextBindingId(topic: string, topicBytes?: number): number {
    const length = topicBytes ?? utf8Length(topic, 7);
    // A Topic Alias property takes 3 bytes, so topics of 3 bytes or fewer never save bytes.
    if (length < 4) return 0;
    const free = this.recycled.at(-1) ?? (this.next <= this.maximum ? this.next : 0);
    if (free !== 0) {
      if (length >= 7 || this.candidates.has(topic)) return free;
      this.rememberCandidate(topic);
      return 0;
    }
    if (!this.candidates.has(topic)) {
      this.rememberCandidate(topic);
      return 0;
    }
    return this.bindings.values().next().value ?? 0;
  }

  commitBinding(topic: string, id: number): string | undefined {
    this.candidates.delete(topic);
    let evicted: string | undefined;
    if (this.recycled.at(-1) === id) {
      this.recycled.pop();
    } else if (this.next === id && this.next <= this.maximum) {
      this.next++;
    } else {
      const oldest = this.bindings.entries().next();
      if (oldest.done !== true && oldest.value[1] === id) {
        const [evictedTopic] = oldest.value;
        this.bindings.delete(evictedTopic);
        evicted = evictedTopic;
      } else {
        for (const [key, value] of this.bindings) {
          if (value === id) {
            this.bindings.delete(key);
            evicted = key;
            break;
          }
        }
      }
    }
    this.bindings.delete(topic);
    this.bindings.set(topic, id);
    this.mruTopic = topic;
    return evicted;
  }

  rollbackBinding(topic: string, id: number, evicted: string | undefined): void {
    if (this.bindings.get(topic) !== id) return;
    this.bindings.delete(topic);
    if (evicted !== undefined) {
      this.bindings.set(evicted, id);
      this.mruTopic = evicted;
    } else {
      if (this.mruTopic === topic) this.mruTopic = undefined;
      this.recycled.push(id);
    }
  }

  private rememberCandidate(topic: string): void {
    if (this.candidates.size >= this.candidateLimit) {
      const oldest = this.candidates.values().next().value;
      if (oldest !== undefined) this.candidates.delete(oldest);
    }
    this.candidates.add(topic);
  }
}
