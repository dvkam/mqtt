import { createBrowserClient } from 'durable-mqtt/browser';
import { summarizeLatencies } from '../experiments/latencies.js';

const topic = 'bench/browser/echo';

export async function measureEcho(options: Readonly<{ url: string; qos: 0 | 1; warmup: number; iterations: number }>) {
  const { url, qos, warmup, iterations } = options;
  const controller = new AbortController();
  const decoder = new TextDecoder();
  let expectedPayload = '';
  let echo: (() => void) | undefined;
  let rejectEcho: ((reason: Readonly<Error>) => void) | undefined;
  let echoCount = 0;
  const client = await createBrowserClient({
    url,
    clientId: 'packed-browser-bench',
    signal: controller.signal,
    onMessage(message: Readonly<{ topic: string; qos: number; payload: Readonly<Uint8Array<Readonly<ArrayBufferLike>>> }>) {
      if (
        echo === undefined ||
        message.topic !== topic ||
        message.qos !== 0 ||
        decoder.decode(message.payload) !== expectedPayload
      ) {
        controller.abort(new Error('Unexpected browser broker echo'));
        return;
      }
      echoCount++;
      const received = echo;
      echo = undefined;
      received();
    },
    onSessionEnd(event) {
      if (event.kind === 'error') rejectEcho?.(event.error);
    },
  }).connect();

  const deadline = setTimeout(() => {
    controller.abort(new Error('Browser echo workload timed out'));
  }, 30_000);
  const samples: number[] = [];
  const publishOptions = { qos };
  let startedAt = 0;
  let elapsed = 0;
  try {
    await client.subscribe(topic);
    for (let index = 0; index < warmup + iterations; index++) {
      const started = performance.now();
      if (index === warmup) startedAt = started;
      expectedPayload = String(index);
      const echoed = new Promise<void>((resolve, reject) => {
        echo = resolve;
        rejectEcho = reject;
      });
      await Promise.all([echoed, client.publish(topic, expectedPayload, publishOptions)]);
      rejectEcho = undefined;
      if (controller.signal.aborted) throw new Error('Browser echo failed');
      if (index >= warmup) samples.push(performance.now() - started);
    }
    elapsed = performance.now() - startedAt;
  } finally {
    clearTimeout(deadline);
    await client.disconnect();
  }
  if (echoCount !== warmup + iterations || controller.signal.aborted) throw new Error('Browser echo count or session failed');
  return { qos, warmup, iterations, echoCount, echoPerSecond: (iterations * 1000) / elapsed, echoMs: summarizeLatencies(samples) };
}

/** Publish `burst` messages in one turn, wait until all of them came back, and repeat. */
export async function measureBursts(options: Readonly<{ url: string; qos: 0 | 1; burst: number; rounds: number }>) {
  const { url, qos, burst, rounds } = options;
  let missing = 0;
  let arrived = () => {};
  const client = await createBrowserClient({
    url,
    clientId: 'packed-browser-burst',
    onMessage() {
      if (--missing === 0) arrived();
    },
  }).connect();
  await client.subscribe(topic);
  const publishOptions = { qos };
  const round = async () => {
    missing = burst;
    const echoed = new Promise<void>((resolve) => {
      arrived = resolve;
    });
    const publishes = Array.from({ length: burst }, async () => client.publish(topic, 'twenty byte payload!', publishOptions));
    await Promise.all([echoed, ...publishes]);
  };
  for (let index = 0; index < rounds / 4; index++) await round();
  const start = performance.now();
  for (let index = 0; index < rounds; index++) await round();
  const elapsed = performance.now() - start;
  await client.disconnect();
  return { qos, burst, rounds, burstMessagesPerSecond: (burst * rounds * 1000) / elapsed };
}

export async function measureConnections(url: string, iterations: number) {
  const connect: number[] = [];
  const disconnect: number[] = [];
  for (let index = 0; index < iterations; index++) {
    const start = performance.now();
    const client = await createBrowserClient({ url, clientId: 'packed-browser-connect' }).connect();
    const connected = performance.now();
    connect.push(connected - start);
    await client.disconnect();
    disconnect.push(performance.now() - connected);
  }
  return { firstConnectMs: connect[0], connectMs: summarizeLatencies(connect), disconnectMs: summarizeLatencies(disconnect) };
}
