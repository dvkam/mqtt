import { MqttError } from './mqttError.ts';

/**
 * The DISCONNECT reason of a `ProtocolInputError`: Malformed Packet, Protocol Error, Topic Alias invalid, or QoS not
 * supported for a PUBLISH above the QoS that the client's handlers support.
 */
export type ProtocolInputCode = 0x81 | 0x82 | 0x94 | 0x9b;

/** Malformed or out-of-profile input from the broker. It ends the session, and `reasonCode` is the DISCONNECT reason. */
export class ProtocolInputError extends MqttError {
  declare readonly code: 'ERR_MQTT_PROTOCOL';
  /** The DISCONNECT reason for this input. */
  declare readonly reasonCode: ProtocolInputCode;

  /** Create an error with the code `ERR_MQTT_PROTOCOL` and this DISCONNECT reason. */
  constructor(message: string, reasonCode: ProtocolInputCode) {
    super('ERR_MQTT_PROTOCOL', message, { reasonCode });
  }
}

export function brokerPacketDirectionError(command: string): ProtocolInputError {
  return new ProtocolInputError('Unexpected MQTT packet from broker: ' + command.toUpperCase(), 0x82);
}
