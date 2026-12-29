import { MqttError } from './mqttError.js';
import type { ReadonlyDeep } from './util/bytes.js';

/** How the opening ended. Every value but the first two completes the message of the error that is thrown. */
type Opening = 'open' | 'aborted' | 'handshake failed' | 'subprotocol was not negotiated' | 'lacks bufferedAmount';

/** Open a binary MQTT WebSocket. The returned socket retains native send and close semantics. */
export async function openMqttWebSocket(url: string | ReadonlyDeep<URL>, signal?: Readonly<AbortSignal>) {
  if (signal?.aborted === true) throw signal.reason;
  if (typeof WebSocket === 'undefined')
    throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket requires a native WebSocket implementation');

  const socket = new WebSocket(url, 'mqtt');
  socket.binaryType = 'arraybuffer';
  let abortReason: unknown;
  const outcome = await new Promise<Opening>((resolve) => {
    const cleanup = () => {
      signal?.removeEventListener('abort', aborted);
      socket.removeEventListener('open', opened);
      socket.removeEventListener('close', failed);
      socket.removeEventListener('error', failed);
    };
    const fail = (result: Exclude<Opening, 'open'>) => {
      cleanup();
      if (socket.readyState < WebSocket.CLOSING) socket.close();
      resolve(result);
    };
    const failed = () => {
      fail('handshake failed');
    };
    const aborted = () => {
      abortReason = signal?.reason;
      fail('aborted');
    };
    const opened = () => {
      if (socket.protocol !== 'mqtt') {
        fail('subprotocol was not negotiated');
        return;
      }
      // React Native declares the property and never sets it. Without a count no limit on the unsent bytes can work.
      const unsent: unknown = socket.bufferedAmount;
      if (typeof unsent !== 'number') {
        fail('lacks bufferedAmount');
        return;
      }
      cleanup();
      resolve('open');
    };
    socket.addEventListener('open', opened);
    socket.addEventListener('close', failed);
    socket.addEventListener('error', failed);
    signal?.addEventListener('abort', aborted, { once: true });
    // Reading the caller's URL can abort the attempt before the listener exists.
    if (signal?.aborted === true) aborted();
  });
  if (outcome === 'open') return socket;
  // The caller's own abort reason, read when the abort was observed, passes through unchanged, whatever its type.
  if (outcome === 'aborted') throw abortReason;
  throw new MqttError('ERR_MQTT_TRANSPORT', 'MQTT WebSocket ' + outcome);
}
