import { MqttError } from './mqttError.js';

export interface IdentifierLease {
  readonly messageId: number;
  readonly release: () => void;
}

export class PacketIdentifiers {
  readonly #occupied = new Set<number>();
  #cursor = 0;

  /** Reserve a free Packet Identifier without allocating a lease wrapper or closure. */
  reserveId(): number {
    if (this.#occupied.size === 65_535) throw new MqttError('ERR_MQTT_CAPACITY', 'MQTT packet identifiers exhausted');
    let messageId = this.#cursor;
    do {
      messageId = messageId === 65_535 ? 1 : messageId + 1;
    } while (this.#occupied.has(messageId));
    this.#cursor = messageId;
    this.#occupied.add(messageId);
    return messageId;
  }

  /** Claim a specific free Packet Identifier for a resumed exchange without allocating a lease object. */
  claimId(messageId: number): number {
    this.#occupied.add(messageId);
    return messageId;
  }

  /** Release a Packet Identifier reserved with `reserveId` or claimed with `claimId`. */
  releaseId(messageId: number): void {
    this.#occupied.delete(messageId);
  }

  reserve(): IdentifierLease {
    return this.claim(this.reserveId());
  }

  /**
   * Lease `messageId`, which must be free. `reserve` leases the identifier it picks this way, and a resumed session
   * leases the identifier of each stored publication.
   */
  claim(messageId: number): IdentifierLease {
    this.#occupied.add(messageId);
    let released = false;
    return {
      messageId,
      release: () => {
        if (released) return;
        released = true;
        this.#occupied.delete(messageId);
      },
    };
  }
}
