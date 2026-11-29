import { openNativeWebSocket } from './native-websocket.mjs';
import { encodePacket, PacketDecoder } from 'mqtt/codec';
export { createBrowserClient } from 'mqtt/browser';

/** @param {import('mqtt/codec').WirePacket} packet */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `Readonly<WirePacket>` still fails the rule, because a CONNECT packet holds a Will with writable members. The deep read-only type is internal and this file imports only the published package, so the accepted type would be a hand-written copy of the packet type.
export function codecRoundTrip(packet) {
  return new PacketDecoder().push(encodePacket(packet));
}

/** @param {string} url */
export async function exchange(url) {
  const socket = await openNativeWebSocket(url);
  const listeners = new AbortController();
  let timer;
  try {
    const result = new Promise((resolve, reject) => {
      const fail = () => {
        reject(new Error('WebSocket closed or failed during exchange'));
      };
      const options = { once: true, signal: listeners.signal };
      socket.addEventListener(
        'message',
        // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `event` is typed `MessageEvent<any>`, and `Readonly<MessageEvent<any>>` still fails the rule, so the accepted type would be a hand-written list of the members used here, which has to change with every new use of `event`. The deep read-only type in `src/util/bytes.ts` is not part of the published package, which is all this file imports. `MessageEvent` is declared in `the DOM library`.
        (event) => {
          resolve(Array.from(new Uint8Array(checkedArrayBuffer(event.data))));
        },
        options,
      );
      socket.addEventListener('error', fail, options);
      socket.addEventListener('close', fail, options);
      timer = setTimeout(() => {
        reject(new Error('WebSocket frame did not arrive'));
      }, 3000);
    });
    socket.send(Uint8Array.of(0xc0, 0));
    /** @type {unknown} */ const bytes = await result;
    return { protocol: socket.protocol, bytes };
  } finally {
    clearTimeout(timer);
    listeners.abort();
    socket.close();
  }
}

/**
 * @param {string} url
 * @param {(url: string) => Promise<Pick<WebSocket, 'bufferedAmount' | 'send' | 'close' | 'addEventListener'>>} open
 */
export async function measureQueue(url, open = openNativeWebSocket) {
  const socket = await open(url);
  const budget = 128 * 1024;
  const bytes = new Uint8Array(64 * 1024);
  const closed = new Promise((resolve) => {
    socket.addEventListener('close', resolve, { once: true });
  });
  let admitted = 0;
  let peak = 0;
  let timer;
  try {
    while (admitted < 512 && socket.bufferedAmount + bytes.byteLength <= budget) {
      socket.send(bytes);
      admitted++;
      peak = Math.max(peak, socket.bufferedAmount);
    }
    const nextWouldExceed = socket.bufferedAmount + bytes.byteLength > budget;
    const beforeClose = performance.now();
    await Promise.race([
      closed,
      new Promise((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error('Stalled peer did not close'));
        }, 3000);
      }),
    ]);
    return { admitted, peak, budget, nextWouldExceed, closeMs: performance.now() - beforeClose };
  } finally {
    clearTimeout(timer);
    socket.close();
  }
}

/** @param {unknown} data */
function checkedArrayBuffer(data) {
  if (!(data instanceof ArrayBuffer)) throw new Error('Expected binary WebSocket frame');
  return data;
}
