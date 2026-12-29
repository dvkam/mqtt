import { loneSurrogate } from './utf8.js';
const topicEncoder = new TextEncoder();
const maxTopicBytes = 65_535;
/** A Shared Subscription names a group without wildcards and then a filter (MQTT-4.8.2-1 and MQTT-4.8.2-2). */
const sharedFilter = /^\$share\/[^+#/]+\/./su;

/** Whether `value` is an MQTT 5 UTF-8 string: at most 65,535 bytes, with no U+0000 and no unpaired surrogate. */
export function validateMqttString(value: string): boolean {
  const { length } = value;
  if (length > maxTopicBytes || value.includes('\u0000') || loneSurrogate.test(value)) return false;
  // A UTF-16 code unit uses at most three UTF-8 bytes. A surrogate pair uses four bytes across two units.
  return length <= maxTopicBytes / 3 || topicEncoder.encode(value).byteLength <= maxTopicBytes;
}

function validateTopicString(topic: unknown): topic is string {
  return typeof topic === 'string' && topic.length !== 0 && validateMqttString(topic);
}

/** Check a PUBLISH Topic Name and count its UTF-8 bytes for admission and encoding in the same pass. */
export function topicNameBytes(value: unknown): number | undefined {
  if (typeof value !== 'string' || value.length === 0 || value.length > maxTopicBytes) return undefined;
  // Start with one byte per UTF-16 code unit. A surrogate pair needs four bytes, two more than the starting count.
  let bytes = value.length;
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    if (code <= 0x7f) {
      // U+0000 and the Topic Filter wildcards # and + are forbidden.
      if (code === 0 || code === 0x23 || code === 0x2b) return undefined;
    } else if (code <= 0x7ff) bytes++;
    else if (code < 0xd800 || code > 0xdfff) bytes += 2;
    else {
      if (code > 0xdbff || index + 1 === value.length) return undefined;
      index++;
      const low = value.charCodeAt(index);
      if (low < 0xdc00 || low > 0xdfff) return undefined;
      bytes += 2;
    }
  }
  return bytes <= maxTopicBytes ? bytes : undefined;
}

export function validateTopicName(topic: unknown): boolean {
  return typeof topic === 'string' && !topic.includes('+') && !topic.includes('#') && validateTopicString(topic);
}

/**
 * Validate a Topic Filter's MQTT string and wildcard syntax.
 * Topics can support Multi-level wildcards (‘#’ U+0023) and single-level wildcards (‘+’ U+002B).
 *
 * The multi-level wildcard character MUST be specified either on its own or following a topic level separator.
 * In either case it MUST be the last character specified in the Topic Filter.
 *
 * The single-level wildcard character MUST occupy an entire level of the filter.
 * For example: "+" is valid, "+/tennis/#" is valid, "sport+" is not valid.
 *
 * Topics beginning with $: The Server MUST NOT match Topic Filters starting with a wildcard character with Topic Names
 *
 * Topic names and topic filters must not include the null character (Unicode U+0000)
 *
 * Topic names and Topic Filters are UTF-8 encoded strings; they must not encode to more than 65,535 bytes.
 *
 * @param {String} topic - A topic
 * @returns {Boolean} If the topic is valid, returns true. Otherwise, returns false.
 */
export function validateTopic(topic: unknown) {
  if (!validateTopicString(topic)) return false;
  if (topic.startsWith('$share/') && !sharedFilter.test(topic)) return false;
  if (!topic.includes('+') && !topic.includes('#')) return true;
  const levels: string[] = topic.split('/');

  for (const [levelIndex, level] of levels.entries()) {
    // If SLWC, MUST occupy entire level.
    if (level === '+') {
      continue;
    }

    if (level === '#') {
      // Validate MLWC at end of topic filter.
      return levelIndex === levels.length - 1;
    }

    // Level must not contain more than one MLWC or SLWC character.
    if (level.includes('+') || level.includes('#')) {
      return false;
    }
  }
  return true;
}
