import { validateInboundTopic } from './inboundTopic.js';
import { MqttError } from './mqttError.js';
import { ProtocolInputError } from './protocolInputError.js';

export function resolveInboundTopicAliasMaximum(value: unknown): number {
  if (value === undefined) return 32;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT inboundTopicAliasMaximum must be an integer from 0 to 65535');
  return value;
}

export function createInboundTopicResolver(maximum: number) {
  const topics = new Map<number, string>();
  const resolve = (topic: string, alias: number | undefined): string => {
    if (alias === undefined) {
      validateInboundTopic(topic, false);
      return topic;
    }
    if (alias > maximum) throw new ProtocolInputError('MQTT Topic Alias exceeds the advertised maximum', 0x94);
    if (topic.length !== 0) {
      validateInboundTopic(topic, false);
      topics.set(alias, topic);
      return topic;
    }
    const bound = topics.get(alias);
    if (bound === undefined) throw new ProtocolInputError('Unbound MQTT Topic Alias', 0x82);
    return bound;
  };
  return {
    resolve,
    clear: () => {
      topics.clear();
    },
  };
}
