const commands = [
  'auth',
  'connack',
  'connect',
  'disconnect',
  'pingreq',
  'pingresp',
  'puback',
  'pubcomp',
  'publish',
  'pubrel',
  'pubrec',
  'suback',
  'subscribe',
  'unsuback',
  'unsubscribe',
] as const;

type Command = (typeof commands)[number];
type Direction = 'inbound' | 'outbound';
const allowedCommands: ReadonlySet<string> = new Set(commands);

/** An event for logs. It has no topic, payload or credential. */
export type ClientDiagnostic =
  | Readonly<{
      kind: 'packet';
      /** `inbound` for a packet from the broker and `outbound` for one from the client. */
      direction: Direction;
      /** The type of the packet. */
      command: Command;
    }>
  | Readonly<{
      kind: 'connection';
      /** `active` once the session can be used and `retired` once it ended. */
      state: 'active' | 'retired';
    }>
  /** The client refused a message with reason code 0x83, because no handler took it. */
  | Readonly<{ kind: 'refused'; qos: 1 }>
  /** The client dropped a message, because no handler took it. At QoS 2 it accepted the message first. */
  | Readonly<{
      kind: 'dropped';
      /** The QoS of the message. */
      qos: 0 | 2;
    }>;

/** Receives the events of `onDiagnostic`. The client ignores an error that it throws. */
export type DiagnosticObserver = (this: void, event: ClientDiagnostic) => void | Promise<void>;

export async function notifyObserver<Event>(observer: (event: Event) => void | Promise<void>, event: Event): Promise<void> {
  try {
    await observer(event);
  } catch {
    // Observer failures cannot replace a protocol result.
  }
}

export function reportPacket(observer: DiagnosticObserver, direction: Direction, command: Command): void {
  if (allowedCommands.has(command)) void notifyObserver(observer, { kind: 'packet', direction, command });
}

export function packetSender<Packet extends Readonly<{ cmd: Command }>, Result>(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The returned function calls `send` on `transport`, which writes a packet to the connection. The rule accepts only a read-only type, and that would be false for this parameter.
  transport: { send(packet: Packet, wait?: boolean, topicBytes?: number): Result },
  observer: DiagnosticObserver | undefined,
): (packet: Packet, wait?: boolean, topicBytes?: number) => Result {
  const send = (packet: Packet, wait?: boolean, topicBytes?: number) => {
    if (topicBytes !== undefined) return transport.send(packet, wait, topicBytes);
    return wait === true ? transport.send(packet, true) : transport.send(packet);
  };
  if (observer === undefined) return send;
  return (packet, wait, topicBytes) => {
    const { cmd } = packet;
    const sent = send(packet, wait, topicBytes);
    reportPacket(observer, 'outbound', cmd);
    return sent;
  };
}

export function packetReceiver<Packet extends Readonly<{ cmd: Command }>>(
  receive: (packet: Packet) => void,
  observer: DiagnosticObserver | undefined,
  listening: () => boolean,
): (packet: Packet) => void {
  if (observer === undefined) return receive;
  return (packet) => {
    if (!listening()) return;
    const { cmd } = packet;
    receive(packet);
    reportPacket(observer, 'inbound', cmd);
  };
}
