import type { PublishResult } from './session.js';
import { copyUserProperties } from './userProperties.js';
import type { PacketIdentifiers } from './packetIdentifiers.js';
import type { Operation, Operations } from './operations.js';
import type { PublicationAdmission } from './publicationAdmission.js';
import { MqttError, type MqttErrorDetails } from './mqttError.js';

/** The caller's signal on a publication. */
interface Cancellation {
  readonly detach: () => void;
  readonly cancelIfAborted: () => boolean;
}

interface Publication<Item> {
  readonly outgoing: Item;
  readonly budget: number;
  readonly resolve: (result: PublishResult) => void;
  readonly reject: (reason: unknown) => void;
  /** Undefined without a signal, so a publication without one allocates no cancellation. */
  readonly cancellation: Cancellation | undefined;
}

// QoS 2 exchange phases as small integers so all exchanges stay monomorphic without string literals.
const phaseQosOne = 0;
const phasePublish = 1;
const phaseAccepted = 2;
const phaseRelease = 3;
const phaseComplete = 4;

// Bit flags stored in one integer on each exchange instead of ten separate boolean fields.
const flagIdHeld = 1;
const flagWritten = 2;
const flagRetired = 4;
const flagFailed = 8;
const flagFinished = 16;
const flagQueuedSettle = 32;
const flagReleaseStarted = 64;
const flagReleaseWritten = 128;
const flagDirectPublish = 256;
const flagDirectRelease = 512;
const flagResent = 1024;

export interface OutboundDriver<Item, Packet> {
  readonly packet: (outgoing: Item, messageId: number) => Packet;
  readonly publish: (packet: Packet, outgoing: Item) => Promise<void>;
  readonly wrote: () => void;
  readonly failed: (packet: Packet | undefined, reason: unknown) => Error;
  readonly ended: () => Error | undefined;
  readonly release: (messageId: number) => Promise<void>;
  readonly resend?: (outgoing: Item | undefined, messageId: number) => Promise<void>;
  readonly durable?: (outgoing: Item | undefined, messageId: number) => Promise<void>;
  readonly commitRefusal?: () => Promise<void>;
}

interface Exchange<Item, Packet> {
  readonly outgoing: Item;
  budget: number;
  readonly resolve: (result: PublishResult) => void;
  readonly reject: (reason: unknown) => void;
  readonly cancellation: Cancellation | undefined;
  readonly messageId: number;
  flags: number;
  /** The PUBACK reason code at QoS 1 and the PUBREC reason code at QoS 2. */
  code: number | undefined;
  details: Details | undefined;
  /** 0 for QoS 1, or 1..4 for QoS 2 publish/accepted/release/complete. */
  phase: number;
  packet: Packet | undefined;
  pubDeadline: Operation | undefined;
  relDeadline: Operation | undefined;
}

const noneInFlight: readonly never[] = [];

/**
 * An exchange that a resumed session continues, with the Packet Identifier the caller claimed for it. `phase` is absent
 * at QoS 1. At QoS 2, `publish` sends the PUBLISH again and `release` sends only the PUBREL.
 */
export type Resumed<Item> = readonly [
  outgoing: Item,
  messageId: number,
  phase?: 'publish' | 'release' | undefined,
  budget?: number,
];

function ignore(): void {}

// Synchronous capture for `new Promise(capture)` so `enqueue` allocates no wrapper object or executor closure.
let capturedResolve: (result: PublishResult) => void = ignore;
let capturedReject: (reason: unknown) => void = ignore;
function capture(resolve: (result: PublishResult) => void, reject: (reason: unknown) => void): void {
  capturedResolve = resolve;
  capturedReject = reject;
}

/** A PUBLISH of an earlier connection that waits for a quota slot. `twoPhase` is true at QoS 2. */
interface Resend<Item> {
  readonly outgoing: Item;
  readonly budget: number;
  readonly messageId: number;
  readonly twoPhase: boolean;
}

const accepted = Object.freeze({ reasonCode: 0 } as const);
const noSubscribers = Object.freeze({ reasonCode: 16 } as const);

type Details = Readonly<Pick<MqttErrorDetails, 'reasonString' | 'userProperties'>>;

/**
 * Ordered QoS 1 and QoS 2 exchanges under one Receive Maximum quota. The class keeps the name of its first use, which
 * the message-path manifest and the verification models cite. `Item` is the publication the session hands to the driver;
 * the queue never reads it. A QoS 2 exchange keeps its quota slot and Packet Identifier until its PUBCOMP, or until a
 * PUBREC with a reason code of 0x80 or above.
 */
export class OutboundQosOne<Item, Packet = unknown> {
  readonly #queued = new Set<Publication<Item>>();
  readonly #resends: Resend<Item>[] = [];
  // Whether queued publications wait for `releaseQueued`, because resends are not all written yet.
  #holding = false;
  readonly #active = new Map<number, Exchange<Item, Packet>>();
  #quota: number;
  #savedQuota?: number;

  readonly #identifiers: Pick<PacketIdentifiers, 'reserveId' | 'releaseId'>;
  readonly #operations: Pick<Operations, 'publicationDeadline' | 'end'>;
  readonly #publications: Pick<PublicationAdmission, 'release'>;
  readonly #driver: OutboundDriver<Item, Packet>;
  readonly #dispatched: ((outgoing: Item, messageId: number) => void) | undefined;
  readonly #twoPhase: (outgoing: Item) => boolean;
  #stopped?: Error;
  #activeSettled?: () => void;
  #draining = false;

  // Single-item slots so sequential writes attach bound methods instead of allocating per-write closures.
  #soloPublish?: Exchange<Item, Packet>;
  #soloRelease?: Exchange<Item, Packet>;
  // Shared microtask queues so PUBACK, PUBCOMP and PUBREC settle or release outside packet callbacks without closures.
  readonly #toSettle: (Exchange<Item, Packet> | undefined)[] = [];
  #settleScheduled = false;
  readonly #toRelease: (Exchange<Item, Packet> | undefined)[] = [];
  #releaseScheduled = false;
  #releaseBatchClosed = false;

  constructor(
    quota: number,
    identifiers: Pick<PacketIdentifiers, 'reserveId' | 'releaseId'>,
    operations: Pick<Operations, 'publicationDeadline' | 'end'>,
    publications: Pick<PublicationAdmission, 'release'>,
    driver: OutboundDriver<Item, Packet>,
    twoPhase: (outgoing: Item) => boolean,
    dispatched?: (outgoing: Item, messageId: number) => void,
  ) {
    this.#quota = quota;
    this.#identifiers = identifiers;
    this.#operations = operations;
    this.#publications = publications;
    this.#driver = driver;
    this.#twoPhase = twoPhase;
    this.#dispatched = dispatched;
  }

  readonly #soloPubDone = (): void => {
    const exchange = this.#soloPublish;
    this.#soloPublish = undefined;
    if (exchange !== undefined) this.#onPublishWritten(exchange);
  };

  readonly #soloPubFail = (reason: unknown): void => {
    const exchange = this.#soloPublish;
    this.#soloPublish = undefined;
    if (exchange !== undefined) this.#failPublish(exchange, reason);
  };

  readonly #soloRelDone = (): void => {
    const exchange = this.#soloRelease;
    this.#soloRelease = undefined;
    if (exchange !== undefined) this.#onReleaseWritten(exchange);
  };

  readonly #soloRelFail = (reason: unknown): void => {
    const exchange = this.#soloRelease;
    this.#soloRelease = undefined;
    if (exchange !== undefined) this.#failRelease(exchange, reason);
  };

  readonly #flushSettle = (): void => {
    this.#settleScheduled = false;
    this.#drainQueue(false);
  };

  readonly #flushRelease = (): void => {
    this.#releaseScheduled = false;
    this.#releaseBatchClosed = false;
    this.#drainQueue(true);
  };

  #drainQueue(forRelease: boolean): void {
    const list = forRelease ? this.#toRelease : this.#toSettle;
    // A write can deliver another acknowledgment. Its reply belongs to the next microtask.
    const count = list.length;
    for (let index = 0; index < count; index++) {
      const entry = list[index];
      list[index] = undefined;
      if (entry !== undefined) {
        if (forRelease) this.#sendDirectRelease(entry);
        else this.#settleDirect(entry);
      }
    }
    if (list.length === count) list.length = 0;
    else list.splice(0, count);
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every QoS 1 and QoS 2 publish. docs/measurements.md#fewer-objects-per-publish records the cost.
  enqueue(outgoing: Item, budget: number, signal?: Readonly<AbortSignal>): Promise<PublishResult> {
    if (this.#stopped) {
      this.#publications.release(budget);
      return Promise.reject(this.#stopped);
    }
    const promise = new Promise<PublishResult>(capture);
    const resolve = capturedResolve;
    const reject = capturedReject;
    capturedResolve = ignore;
    capturedReject = ignore;
    if (signal === undefined) {
      // A publication that can go out now does not enter the queue or allocate a Publication wrapper.
      if (
        this.#queued.size === 0 &&
        this.#resends.length === 0 &&
        !this.#holding &&
        !this.#draining &&
        this.#active.size < this.#quota
      ) {
        this.#draining = true;
        try {
          this.#dispatch(outgoing, budget, resolve, reject, undefined);
        } finally {
          this.#draining = false;
        }
      } else this.#queued.add({ outgoing, budget, resolve, reject, cancellation: undefined });
    } else this.#queueCancelable(outgoing, budget, resolve, reject, signal);
    this.#drain();
    return promise;
  }

  /** Queue a publication that leaves when `signal` aborts. It is separate, so a publish without a signal pays nothing. */
  #queueCancelable(
    outgoing: Item,
    budget: number,
    resolve: (result: PublishResult) => void,
    reject: (reason: unknown) => void,
    signal: Readonly<AbortSignal>,
  ): void {
    let observed: AbortSignal | undefined;
    const detach = () => {
      observed?.removeEventListener('abort', cancel);
    };
    const cancel = () => {
      detach();
      if (this.#queued.delete(publication)) this.#publications.release(budget);
      reject(observed?.reason);
    };
    const cancelIfAborted = () => {
      if (observed?.aborted !== true) return false;
      cancel();
      return true;
    };
    const publication: Publication<Item> = { outgoing, budget, resolve, reject, cancellation: { detach, cancelIfAborted } };
    // Observing the signal can run code that ends the session, so `stop` must already find the publication here.
    this.#queued.add(publication);
    try {
      // A listener on the caller's signal can stop event propagation.
      observed = AbortSignal.any([signal]);
      observed.addEventListener('abort', cancel, { once: true });
    } catch (reason) {
      detach();
      if (this.#queued.delete(publication)) this.#publications.release(budget);
      reject(reason instanceof Error ? reason : new Error('Unable to observe publish cancellation'));
      return;
    }
    // `stop` detaches too early when it ran before the listener was registered.
    if (this.#stopped) detach();
    else cancelIfAborted();
  }

  /**
   * Continue the exchanges of an earlier connection in the order given. A PUBLISH goes out again when the quota has a slot
   * for it. Every PUBREL starts here, because the quota holds back only PUBLISH packets (MQTT 5 section 4.9). Its exchange
   * still takes a slot from the PUBLISH packets that follow until its PUBCOMP. Queued publications stay queued, and so
   * cancelable, until `releaseQueued`.
   */
  resume(entries: readonly Resumed<Item>[], limit?: number): void {
    // Limit the entire ordered replay while a smaller outbox window drains. A later direct publication cannot pass it.
    if (limit !== undefined && limit < this.#quota) {
      this.#savedQuota = this.#quota;
      this.#quota = limit;
    }
    this.#holding = true;
    for (const [outgoing, messageId, phase, budget = 0] of entries) {
      if (phase === 'release') this.#writeOne(outgoing, budget, ignore, ignore, undefined, messageId, true, true, true);
      else this.#resends.push({ outgoing, budget, messageId, twoPhase: phase === 'publish' });
    }
    this.#drain();
  }

  /** Dispatch the queued publications that `resume` held back. */
  releaseQueued(): void {
    this.#quota = this.#savedQuota ?? this.#quota;
    this.#holding = false;
    this.#drain();
  }

  /** Returns `resent` or `sent` when the PUBACK matches an active QoS 1 exchange, and undefined otherwise. */
  accept(messageId: number, code: number, details: Details): 'resent' | 'sent' | undefined {
    const exchange = this.#active.get(messageId);
    if (exchange === undefined || exchange.code !== undefined || exchange.phase !== phaseQosOne) return undefined;
    exchange.code = code;
    exchange.details = details;
    if ((exchange.flags & flagWritten) !== 0) this.#scheduleSettle(exchange);
    return (exchange.flags & flagResent) !== 0 ? 'resent' : 'sent';
  }

  /**
   * A PUBREC arrived. Returns `resent` or `sent` when it is the first PUBREC of an active QoS 2 exchange. Returns
   * `ignored` when the Packet Identifier belongs to another exchange, which the PUBREC leaves as it is. That exchange is
   * active, or it is a PUBLISH of an earlier connection that waits for a quota slot and goes out again. Returns undefined
   * when no exchange has the Packet Identifier.
   */
  received(messageId: number, code: number, details: Details): 'resent' | 'sent' | 'ignored' | undefined {
    const exchange = this.#active.get(messageId);
    if (exchange === undefined) return this.#resends.some(({ messageId: id }) => id === messageId) ? 'ignored' : undefined;
    if (exchange.phase !== phasePublish || exchange.code !== undefined) return 'ignored';
    exchange.code = code;
    exchange.details = details;
    if ((exchange.flags & flagWritten) !== 0) this.#endDeadline(exchange, false);
    if (code >= 128) {
      if ((exchange.flags & flagWritten) !== 0) this.#scheduleSettle(exchange);
    } else {
      exchange.phase = phaseAccepted;
      // MQTT-4.6.0-4: each PUBREL goes out when its PUBREC arrives, so in PUBREC order, also while a PUBLISH write is pending.
      const durable = this.#driver.durable;
      if (durable !== undefined) {
        exchange.flags = (exchange.flags | flagReleaseStarted) & ~flagDirectRelease;
        this.#attachRelease(exchange, durable(undefined, messageId));
      } else {
        exchange.relDeadline = this.#operations.publicationDeadline();
        this.#scheduleRelease(exchange);
      }
    }
    return (exchange.flags & flagResent) !== 0 ? 'resent' : 'sent';
  }

  /** A reply for an unknown identifier has its own microtask. Later PUBRELs must follow that reply. */
  closeReleaseBatch(): void {
    if (this.#releaseScheduled) this.#releaseBatchClosed = true;
  }

  /** The commit has its own deadline. Start the exchange deadline only when the durable PUBLISH can leave. */
  publishing(messageId: number): void {
    const exchange = this.#active.get(messageId);
    if (exchange !== undefined) exchange.pubDeadline = this.#operations.publicationDeadline();
  }

  /** The PUBREL of an exchange is about to reach the transport, so a PUBCOMP can answer it from now on. */
  released(messageId: number): void {
    const exchange = this.#active.get(messageId);
    if (exchange?.phase !== phaseAccepted) return;
    // A resumed PUBREL already has a deadline. A new durable PUBREL has just finished waiting for its commit.
    exchange.relDeadline ??= this.#operations.publicationDeadline();
    exchange.phase = phaseRelease;
  }

  /** Returns `resent` or `sent` when the PUBCOMP answers the PUBREL of an active QoS 2 exchange, and undefined otherwise. */
  completed(messageId: number, _code: number): 'resent' | 'sent' | undefined {
    const exchange = this.#active.get(messageId);
    if (exchange?.phase !== phaseRelease) return undefined;
    exchange.phase = phaseComplete;
    if ((exchange.flags & flagReleaseWritten) !== 0) {
      this.#endDeadline(exchange, true);
      if ((exchange.flags & flagWritten) !== 0) this.#scheduleSettle(exchange);
    }
    return (exchange.flags & flagResent) !== 0 ? 'resent' : 'sent';
  }

  get hasActive(): boolean {
    return this.#active.size > 0;
  }

  get activeCount(): number {
    return this.#active.size;
  }

  /** Rejects the queued publications and drops the resends that have not started. Returns how many resends it dropped. */
  stop(reason: Readonly<Error>): number {
    this.#stopped ??= reason;
    for (const publication of this.#queued) {
      publication.cancellation?.detach();
      this.#publications.release(publication.budget);
      publication.reject(this.#stopped);
    }
    this.#queued.clear();
    const dropped = this.#resends.length;
    for (const { budget, messageId } of this.#resends) {
      this.#publications.release(budget);
      this.#identifiers.releaseId(messageId);
    }
    this.#resends.length = 0;
    return dropped;
  }

  /**
   * Rejects every publication with `reason`. Returns what `report` makes of each publication that was written but not
   * settled. `acknowledged` is true when a PUBACK or a PUBREC with a reason below 0x80 arrived.
   */
  retire<Report>(
    reason: Readonly<Error>,
    report: (outgoing: Item, messageId: number, acknowledged: boolean) => Report,
  ): readonly Report[] {
    this.stop(reason);
    let inFlight: Report[] | undefined;
    for (const [messageId, { outgoing, code }] of this.#active)
      (inFlight ??= []).push(report(outgoing, messageId, code !== undefined && code < 128));
    this.#finishActive(reason, false);
    return inFlight ?? noneInFlight;
  }

  #report(exchange: Readonly<Pick<Exchange<Item, Packet>, 'resolve' | 'reject' | 'details'>>, code: number): void {
    const { details } = exchange;
    const reasonString = details?.reasonString;
    const userProperties = copyUserProperties(details?.userProperties);
    if (code === 0 || code === 16) {
      if (reasonString === undefined && userProperties === undefined) exchange.resolve(code === 0 ? accepted : noSubscribers);
      else
        exchange.resolve({
          reasonCode: code,
          ...(reasonString === undefined ? {} : { reasonString }),
          ...(userProperties === undefined ? {} : { userProperties }),
        });
      return;
    }
    exchange.reject(
      new MqttError('ERR_MQTT_REFUSED', 'MQTT publication refused', {
        fatal: false,
        reasonCode: code,
        reasonString,
        userProperties,
      }),
    );
  }

  #finishActive(reason: Readonly<Error>, preserveAcknowledgments: boolean, durableRefusals = false): void {
    for (const exchange of this.#active.values()) {
      const { messageId, code, phase } = exchange;
      exchange.cancellation?.detach();
      // An accepting PUBREC does not settle a QoS 2 publication. Its PUBCOMP does.
      const settled = code !== undefined && (phase === phaseQosOne || phase === phaseComplete || code >= 128);
      if (preserveAcknowledgments && settled && !(durableRefusals && code >= 128)) this.#report(exchange, code);
      else exchange.reject(reason);
      if ((exchange.flags & flagIdHeld) !== 0) {
        exchange.flags &= ~flagIdHeld;
        this.#identifiers.releaseId(messageId);
      }
      exchange.flags |= flagRetired;
      if ((exchange.flags & flagReleaseWritten) !== 0) this.#endDeadline(exchange, true);
      if (
        (exchange.flags & flagWritten) !== 0 &&
        ((exchange.flags & flagReleaseStarted) === 0 || (exchange.flags & flagReleaseWritten) !== 0)
      ) {
        if ((exchange.flags & (flagQueuedSettle | flagFailed)) === 0) this.#scheduleSettle(exchange);
      }
    }
    this.#active.clear();
    this.#reportActiveSettled();
  }

  /** Call after stop(), so no new exchanges can join the set being drained. */
  async waitForActive(timeoutMs: number, durableRefusals: boolean): Promise<void> {
    if (!this.hasActive) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await new Promise<void>((resolve) => {
        this.#activeSettled = resolve;
        timer = setTimeout(() => {
          // disconnect() started the drain, so the session no longer accepts work.
          const expired = new MqttError('ERR_MQTT_TIMEOUT', 'MQTT publish drain expired. Delivery outcome is unknown');
          this.#finishActive(expired, true, durableRefusals);
        }, timeoutMs);
      });
    } finally {
      clearTimeout(timer);
    }
  }

  #reportActiveSettled(): void {
    const settled = this.#activeSettled;
    if (settled === undefined || this.hasActive) return;
    this.#activeSettled = undefined;
    settled();
  }

  #drain(): void {
    if (this.#draining) return;
    this.#draining = true;
    try {
      while (!this.#stopped && this.#active.size < this.#quota) {
        const resend = this.#resends.length === 0 ? undefined : this.#resends.shift();
        if (resend !== undefined) {
          this.#writeOne(resend.outgoing, resend.budget, ignore, ignore, undefined, resend.messageId, resend.twoPhase, true, false);
          continue;
        }
        if (this.#holding) break;
        // An iterator for an empty queue would cost every message an object.
        if (this.#queued.size === 0) break;
        const publication = this.#queued.values().next().value;
        if (publication === undefined) break;
        if (publication.cancellation?.cancelIfAborted() === true) continue;
        this.#queued.delete(publication);
        this.#dispatch(publication.outgoing, publication.budget, publication.resolve, publication.reject, publication.cancellation);
      }
    } finally {
      this.#draining = false;
    }
  }

  #dispatch(
    outgoing: Item,
    budget: number,
    resolve: (result: PublishResult) => void,
    reject: (reason: unknown) => void,
    cancellation: Cancellation | undefined,
  ): void {
    let messageId = 0;
    try {
      messageId = this.#identifiers.reserveId();
      this.#dispatched?.(outgoing, messageId);
    } catch (reason) {
      if (messageId !== 0) this.#identifiers.releaseId(messageId);
      cancellation?.detach();
      this.#publications.release(budget);
      reject(reason);
      return;
    }
    this.#writeOne(outgoing, budget, resolve, reject, cancellation, messageId, this.#twoPhase(outgoing), false, false);
  }

  /**
   * Unified state machine for QoS 1 and QoS 2 exchanges (new, durable and resumed). Avoids per-publish acknowledgment
   * promises and per-publish closures on the common sequential path while preserving every ordering and retirement rule.
   */
  #writeOne(
    outgoing: Item,
    budget: number,
    resolve: (result: PublishResult) => void,
    reject: (reason: unknown) => void,
    cancellation: Cancellation | undefined,
    messageId: number,
    twoPhase: boolean,
    resent: boolean,
    released: boolean,
  ): void {
    const driver = this.#driver;
    const directPublish = !resent && driver.durable === undefined;
    const flags =
      flagIdHeld |
      (resent ? flagResent : 0) |
      (directPublish ? flagDirectPublish : 0) |
      (released ? flagWritten | flagReleaseStarted : 0);
    const exchange: Exchange<Item, Packet> = {
      outgoing,
      budget,
      resolve,
      reject,
      cancellation,
      messageId,
      flags,
      code: released ? 0 : undefined,
      details: undefined,
      phase: twoPhase ? (released ? phaseAccepted : phasePublish) : phaseQosOne,
      packet: undefined,
      pubDeadline: undefined,
      relDeadline: undefined,
    };
    this.#active.set(messageId, exchange);
    if (released) {
      try {
        exchange.relDeadline = this.#operations.publicationDeadline();
        const resend = driver.resend;
        if (resend !== undefined) this.#attachRelease(exchange, resend(undefined, messageId));
      } catch (reason) {
        this.#failRelease(exchange, reason);
      }
      return;
    }
    const useSolo = this.#soloPublish === undefined;
    if (useSolo) this.#soloPublish = exchange;
    let sent: Promise<void>;
    try {
      if (directPublish || resent) exchange.pubDeadline = this.#operations.publicationDeadline();
      if (directPublish) {
        const packet = driver.packet(outgoing, messageId);
        exchange.packet = packet;
        sent = driver.publish(packet, outgoing);
      } else {
        sent = (resent ? driver.resend : driver.durable)?.(outgoing, messageId) ?? Promise.resolve();
      }
    } catch (reason) {
      if (this.#soloPublish === exchange) this.#soloPublish = undefined;
      this.#failPublish(exchange, reason);
      return;
    }
    if (useSolo) void sent.then(this.#soloPubDone, this.#soloPubFail);
    else
      void sent.then(
        () => {
          this.#onPublishWritten(exchange);
        },
        (reason: unknown) => {
          this.#failPublish(exchange, reason);
        },
      );
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The write callbacks update the exchange they receive. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #attachRelease(exchange: Exchange<Item, Packet>, sent: Readonly<Promise<void>>): void {
    if (this.#soloRelease === undefined) {
      this.#soloRelease = exchange;
      void sent.then(this.#soloRelDone, this.#soloRelFail);
    } else
      void sent.then(
        () => {
          this.#onReleaseWritten(exchange);
        },
        (reason: unknown) => {
          this.#failRelease(exchange, reason);
        },
      );
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. Clearing the handle prevents ending the same deadline twice. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #endDeadline(exchange: Exchange<Item, Packet>, forRelease: boolean): void {
    const deadline = forRelease ? exchange.relDeadline : exchange.pubDeadline;
    if (deadline === undefined) return;
    if (forRelease) exchange.relDeadline = undefined;
    else exchange.pubDeadline = undefined;
    this.#operations.end(deadline);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The queue flag prevents settling an exchange twice. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #scheduleSettle(exchange: Exchange<Item, Packet>): void {
    if ((exchange.flags & (flagQueuedSettle | flagFinished)) !== 0) return;
    exchange.flags |= flagQueuedSettle;
    this.#toSettle.push(exchange);
    if (!this.#settleScheduled) {
      this.#settleScheduled = true;
      queueMicrotask(this.#flushSettle);
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The queued write advances this exchange to the release phase. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #scheduleRelease(exchange: Exchange<Item, Packet>): void {
    if (this.#releaseBatchClosed) {
      queueMicrotask(this.#sendDirectRelease.bind(this, exchange));
      return;
    }
    this.#toRelease.push(exchange);
    if (!this.#releaseScheduled) {
      this.#releaseScheduled = true;
      queueMicrotask(this.#flushRelease);
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The write callback records completion before testing for an acknowledgment. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #onPublishWritten(exchange: Exchange<Item, Packet>): void {
    if ((exchange.flags & flagDirectPublish) !== 0) this.#driver.wrote();
    exchange.flags |= flagWritten;
    if (exchange.phase === phaseQosOne) {
      // A terminal session already rejected the caller and removed the exchange. Its bytes stay until this write.
      if ((exchange.flags & flagRetired) !== 0 || exchange.code !== undefined) this.#settleDirect(exchange);
      return;
    }
    const { code } = exchange;
    if (code !== undefined) {
      this.#endDeadline(exchange, false);
      if (code >= 128) {
        this.#settleDirect(exchange);
        return;
      }
    }
    if ((exchange.flags & (flagRetired | flagFailed)) !== 0 || exchange.phase === phaseComplete) {
      if ((exchange.flags & (flagRetired | flagFailed)) !== 0) this.#endDeadline(exchange, false);
      if ((exchange.flags & flagReleaseStarted) === 0 || (exchange.flags & flagReleaseWritten) !== 0) this.#settleDirect(exchange);
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. A failed write changes the exchange and ends its deadlines. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #failPublish(exchange: Exchange<Item, Packet>, reason: unknown): void {
    exchange.flags |= flagFailed | flagWritten;
    this.#endDeadline(exchange, false);
    this.#endDeadline(exchange, true);
    const failure =
      (exchange.flags & flagDirectPublish) !== 0 && exchange.packet !== undefined
        ? this.#driver.failed(exchange.packet, reason)
        : reason;
    if ((exchange.flags & flagRetired) === 0) exchange.reject(failure);
    if ((exchange.flags & flagReleaseStarted) === 0 || (exchange.flags & flagReleaseWritten) !== 0) this.#settleDirect(exchange);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The phase must change before a synchronous PUBCOMP can arrive. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #sendDirectRelease(exchange: Exchange<Item, Packet>): void {
    if ((exchange.flags & (flagRetired | flagFailed)) !== 0) {
      this.#endDeadline(exchange, true);
      if ((exchange.flags & flagWritten) !== 0) this.#settleDirect(exchange);
      return;
    }
    // MQTT-3.14.4-1: a PUBREC that arrives once DISCONNECT is due gets no PUBREL. The exchange stays for a resume.
    const ended = this.#driver.ended();
    if (ended !== undefined) {
      this.#endDeadline(exchange, true);
      exchange.flags |= flagFailed;
      exchange.reject(ended);
      if ((exchange.flags & flagWritten) !== 0) this.#settleDirect(exchange);
      return;
    }
    // Only a PUBCOMP that arrives from here on answers this PUBREL.
    exchange.phase = phaseRelease;
    exchange.flags |= flagReleaseStarted | flagDirectRelease;
    try {
      this.#attachRelease(exchange, this.#driver.release(exchange.messageId));
    } catch (reason) {
      this.#failRelease(exchange, reason);
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The write callback records completion before testing for PUBCOMP. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #onReleaseWritten(exchange: Exchange<Item, Packet>): void {
    if ((exchange.flags & flagDirectRelease) !== 0) this.#driver.wrote();
    exchange.flags |= flagReleaseWritten;
    if (exchange.phase === phaseComplete || (exchange.flags & (flagRetired | flagFailed)) !== 0) {
      this.#endDeadline(exchange, true);
      if ((exchange.flags & flagWritten) !== 0) this.#settleDirect(exchange);
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The write failure must survive until the PUBLISH write settles. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #failRelease(exchange: Exchange<Item, Packet>, reason: unknown): void {
    exchange.flags |= flagReleaseWritten;
    this.#endDeadline(exchange, true);
    const failure = (exchange.flags & flagDirectRelease) !== 0 ? this.#driver.failed(undefined, reason) : reason;
    if ((exchange.flags & flagFailed) === 0) {
      exchange.flags |= flagFailed;
      if ((exchange.flags & flagRetired) === 0) exchange.reject(failure);
    }
    if ((exchange.flags & flagWritten) !== 0) this.#settleDirect(exchange);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. Marking the exchange finished prevents a second settlement. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #settleDirect(exchange: Exchange<Item, Packet>): void {
    if ((exchange.flags & flagFinished) !== 0) return;
    exchange.flags |= flagFinished;
    this.#endDeadline(exchange, false);
    this.#endDeadline(exchange, true);
    const { code } = exchange;
    if ((exchange.flags & (flagRetired | flagFailed)) === 0 && code !== undefined) {
      if (code >= 128 && (exchange.flags & flagResent) === 0 && this.#driver.commitRefusal !== undefined) {
        void this.#driver.commitRefusal().then(
          () => {
            if ((exchange.flags & flagRetired) === 0) this.#report(exchange, code);
            this.#finish(exchange);
          },
          (reason: unknown) => {
            if ((exchange.flags & flagRetired) === 0) exchange.reject(reason);
            this.#finish(exchange);
          },
        );
        return;
      }
      this.#report(exchange, code);
    }
    this.#finish(exchange);
  }

  /** Return what a settled exchange held, and dispatch what waited for its quota slot. */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. Clearing the byte count and identifier flag prevents a second release. A closure over the record costs about 96 bytes (docs/measurements.md#callbacks-for-pending-writes).
  #finish(exchange: Exchange<Item, Packet>): void {
    exchange.cancellation?.detach();
    const { budget } = exchange;
    if (budget > 0) {
      exchange.budget = 0;
      this.#publications.release(budget);
    }
    if (this.#active.get(exchange.messageId) === exchange) this.#active.delete(exchange.messageId);
    if ((exchange.flags & flagIdHeld) !== 0) {
      exchange.flags &= ~flagIdHeld;
      this.#identifiers.releaseId(exchange.messageId);
    }
    if (this.#activeSettled !== undefined) this.#reportActiveSettled();
    this.#drain();
  }
}
