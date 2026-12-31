import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { createTcpClient } from 'durable-mqtt';

const host = '127.0.0.1';
const port = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const messages = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 1000);
const cap = Number(process.env['MQTT_OUTBOUND_TOPIC_ALIAS_MAXIMUM'] ?? 0);
const inboundCap = Number(process.env['MQTT_INBOUND_TOPIC_ALIAS_MAXIMUM'] ?? 0);
assert.ok(Number.isSafeInteger(messages) && messages >= 3);
const names = [
  '',
  'CONNECT',
  'CONNACK',
  'PUBLISH',
  'PUBACK',
  'PUBREC',
  'PUBREL',
  'PUBCOMP',
  'SUBSCRIBE',
  'SUBACK',
  'UNSUBSCRIBE',
  'UNSUBACK',
  'PINGREQ',
  'PINGRESP',
  'DISCONNECT',
] as const;
type PacketName = Exclude<(typeof names)[number], ''>;
const fields = [
  'fixed',
  'connectHeader',
  'flags',
  'keepAlive',
  'topic',
  'packetId',
  'propertyLength',
  'properties',
  'reasons',
  'subscriptionOptions',
  'payload',
] as const;
type Field = (typeof fields)[number];
type PacketRow = Record<Field, number> & { count: number; bytes: number };
type Shape = { readonly qos: 0 | 1 | 2; readonly topicBytes: number; readonly payloadBytes: number };

function variable(bytes: ArrayLike<number>, start: number): readonly [number, number] {
  let value = 0;
  for (let width = 1; width <= 4; width++) {
    const byte = bytes[start + width - 1];
    assert.notEqual(byte, undefined, 'truncated MQTT integer');
    if (byte === undefined) throw new Error('Truncated MQTT integer');
    value += (byte & 127) * 128 ** (width - 1);
    if ((byte & 128) === 0) return [value, width];
  }
  throw new Error('Invalid MQTT integer');
}

function scan(input: readonly Readonly<Uint8Array<Readonly<ArrayBufferLike>>>[]) {
  const bytes = Buffer.concat(input);
  const packets: Partial<Record<PacketName, PacketRow>> = {};
  let bindings = 0;
  let compact = 0;
  for (let start = 0; start < bytes.length;) {
    const header = bytes[start] ?? 0;
    const type = names[header >> 4];
    assert.ok(type !== undefined && type !== '', 'unexpected packet type');
    const [body, width] = variable(bytes, start + 1);
    const end = start + 1 + width + body;
    assert.ok(end <= bytes.length, 'incomplete MQTT frame');
    const row = (packets[type] ??= {
      count: 0,
      bytes: 0,
      fixed: 0,
      connectHeader: 0,
      flags: 0,
      keepAlive: 0,
      topic: 0,
      packetId: 0,
      propertyLength: 0,
      properties: 0,
      reasons: 0,
      subscriptionOptions: 0,
      payload: 0,
    });
    row.count++;
    row.bytes += end - start;
    let offset = start;
    const take = (field: Field, length: number) => {
      row[field] += length;
      offset += length;
      assert.ok(offset <= end, type);
    };
    const string = (field: Field) => {
      const length = bytes.readUInt16BE(offset);
      take(field, 2 + length);
      return length;
    };
    const properties = () => {
      const [length, propertyWidth] = variable(bytes, offset);
      take('propertyLength', propertyWidth);
      const propertyStart = offset;
      take('properties', length);
      return length === 3 && bytes[propertyStart] === 0x23;
    };
    take('fixed', 1 + width);
    switch (type) {
      case 'CONNECT':
        string('connectHeader');
        take('connectHeader', 1);
        assert.ok(bytes[offset] === 0 || bytes[offset] === 2, 'expected no Will or credentials');
        take('flags', 1);
        take('keepAlive', 2);
        properties();
        string('payload');
        break;
      case 'CONNACK':
        take('flags', 1);
        take('reasons', 1);
        properties();
        break;
      case 'PUBLISH': {
        const topicLength = string('topic');
        if ((header & 6) !== 0) take('packetId', 2);
        if (properties()) {
          if (topicLength === 0) compact++;
          else bindings++;
        } else assert.ok(topicLength > 0, 'empty topic without alias');
        take('payload', end - offset);
        break;
      }
      case 'PUBACK':
      case 'PUBREC':
      case 'PUBREL':
      case 'PUBCOMP':
        take('packetId', 2);
        if (offset < end) take('reasons', 1);
        if (offset < end) properties();
        break;
      case 'SUBSCRIBE':
      case 'UNSUBSCRIBE':
        take('packetId', 2);
        properties();
        while (offset < end) {
          string('topic');
          if (type === 'SUBSCRIBE') take('subscriptionOptions', 1);
        }
        break;
      case 'SUBACK':
      case 'UNSUBACK':
        take('packetId', 2);
        properties();
        take('reasons', end - offset);
        break;
      case 'DISCONNECT':
        if (offset < end) take('reasons', 1);
        if (offset < end) properties();
        break;
      case 'PINGREQ':
      case 'PINGRESP':
        break;
    }
    assert.equal(offset, end, type);
    start = end;
  }
  let summed = 0;
  for (const row of Object.values(packets)) {
    assert.equal(
      row.bytes,
      fields.reduce((total, field) => total + row[field], 0),
    );
    summed += row.bytes;
  }
  assert.equal(summed, bytes.length);
  return { bytes: bytes.length, packets, aliases: { bindings, compact } };
}

async function run(label: string, shape: readonly Shape[]) {
  const clientBytes: Readonly<Uint8Array<Readonly<ArrayBufferLike>>>[] = [];
  const brokerBytes: Readonly<Uint8Array<Readonly<ArrayBufferLike>>>[] = [];
  const proxy = createServer({ allowHalfOpen: true }, (socket) => {
    const broker = createConnection({ host, port, allowHalfOpen: true });
    socket.setNoDelay(true);
    broker.setNoDelay(true);
    socket.on('data', (bytes: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      clientBytes.push(bytes);
    });
    broker.on('data', (bytes: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      brokerBytes.push(bytes);
    });
    socket.on('error', () => {
      broker.destroy();
    });
    broker.on('error', () => {
      socket.destroy();
    });
    socket.pipe(broker);
    broker.pipe(socket);
  });
  proxy.listen(0, host);
  await once(proxy, 'listening');
  const address = proxy.address();
  assert.ok(address !== null && typeof address !== 'string');
  const topics = shape.map(({ topicBytes }, index) => ('sites/example/campus' + index + '/sensor/').padEnd(topicBytes, 't'));
  let delivery: { topic: string; qos: number; payload: Uint8Array; resolve: () => void } | undefined;
  const onMessage = (
    packet: Readonly<{ qos: number; topic: string; payload: Readonly<Uint8Array<Readonly<ArrayBufferLike>>> }>,
  ) => {
    assert.ok(delivery, 'unexpected publication');
    const { payload, qos, topic, resolve } = delivery;
    assert.equal(packet.qos, qos);
    assert.equal(packet.topic, topic);
    assert.deepEqual(packet.payload, payload);
    delivery = undefined;
    resolve();
  };
  const maxQos = Math.max(...shape.map(({ qos }) => qos));
  const factory = createTcpClient({
    host,
    port: address.port,
    clientId: 'wire-example-01',
    outboundTopicAliasMaximum: cap,
    inboundTopicAliasMaximum: inboundCap,
    onMessage,
    ...(maxQos > 0 ? { onMessage: onMessage } : {}),
    ...(maxQos > 1 ? { onMessage: onMessage } : {}),
  });
  const totals = [0, 0, 0];
  let brokerAliasMaximum = 0;
  try {
    const client = await factory.connect();
    brokerAliasMaximum = client.connection.topicAliasMaximum;
    try {
      for (const [index, { qos }] of shape.entries()) {
        const topic = topics[index];
        assert.ok(topic !== undefined);
        assert.equal((await client.subscribe(topic, { qos })).grantedQos, qos);
      }
      for (let index = 0; index < messages; index++) {
        const slot = index % shape.length;
        const topic = topics[slot];
        const item = shape[slot];
        assert.ok(topic !== undefined && item !== undefined);
        const { qos, payloadBytes } = item;
        totals[qos] = (totals[qos] ?? 0) + 1;
        const payload = Buffer.alloc(payloadBytes, index & 255);
        const { promise, resolve } = Promise.withResolvers<void>();
        delivery = { payload, qos, topic, resolve };
        await Promise.all([promise, client.publish(topic, payload, { qos })]);
      }
      for (let index = 0; index < 2; index++) {
        await delay(100);
        await client.ping();
      }
      for (const topic of topics) await client.unsubscribe(topic);
    } finally {
      await client.disconnect();
    }
  } finally {
    await new Promise<void>((resolve, reject) => {
      proxy.close((error?: Readonly<Error>) => {
        if (error) reject(error);
        else resolve();
      });
    });
  }
  const sent = scan(clientBytes);
  const received = scan(brokerBytes);
  for (const report of [sent, received]) {
    assert.equal(report.packets.PUBLISH?.count, messages);
    assert.equal(report.packets.PUBACK?.count ?? 0, totals[1]);
    for (const name of ['PUBREC', 'PUBREL', 'PUBCOMP'] as const) assert.equal(report.packets[name]?.count ?? 0, totals[2]);
  }
  const slots = Math.min(cap, brokerAliasMaximum);
  if (slots === 0) {
    assert.equal(sent.aliases.bindings, 0);
    assert.equal(sent.aliases.compact, 0);
  } else if (slots >= shape.length) {
    assert.equal(sent.aliases.bindings, shape.length);
  } else {
    assert.ok(sent.aliases.bindings >= slots);
    // In the second round each topic without an alias is still remembered, so it takes the least recently used alias.
    if (messages >= 2 * shape.length && shape.length - slots <= Math.min(slots * 4, 256))
      assert.ok(sent.aliases.bindings > slots, 'no alias moved to another topic');
  }
  if (slots > 0 && messages > shape.length) assert.ok(sent.aliases.compact > 0, 'no publish used an alias without its topic');
  if (inboundCap === 0) {
    assert.equal(received.aliases.bindings, 0);
    assert.equal(received.aliases.compact, 0);
  } else if (messages > shape.length) {
    assert.ok(received.aliases.bindings > 0 && received.aliases.compact > 0, 'broker did not produce inbound aliases');
  }
  assert.equal(sent.packets.PINGREQ?.count, 2);
  assert.equal(received.packets.PINGRESP?.count, 2);
  return { label, shape, messages, cap, inboundCap, brokerAliasMaximum, sent, received, total: sent.bytes + received.bytes };
}

const watchdog = setTimeout(() => {
  throw new Error('MQTT wire workload timed out');
}, 120_000);
try {
  const mixed = [
    { qos: 0, topicBytes: 60, payloadBytes: 8 },
    { qos: 1, topicBytes: 45, payloadBytes: 24 },
    { qos: 2, topicBytes: 30, payloadBytes: 64 },
  ] as const;
  for (const level of [0, 1, 2] as const) console.log(JSON.stringify(await run('qos' + String(level), [mixed[level]])));
  console.log(JSON.stringify(await run('mixed', mixed)));
} finally {
  clearTimeout(watchdog);
}
