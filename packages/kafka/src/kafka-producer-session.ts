import { systemClock, toErrorInfo } from '@relaybus/core';
import { schedule, type CancelTimer } from '@relaybus/core/internal';
import { EventTooLargeError, PublishTimeoutError, TransportClosedError } from './errors.js';
import type { KafkaProducerLike, KafkaProducerRecord } from './kafka-client.js';
import type { KafkaInjectedProducer } from './kafka-options.js';
import type { KafkaSettings } from './kafka-settings.js';

/** Kafka protocol codes, which both clients report as `code`. */
const MESSAGE_TOO_LARGE = 10;
const RECORD_LIST_TOO_LARGE = 18;
const TOO_LARGE_CODES: readonly unknown[] = [MESSAGE_TOO_LARGE, RECORD_LIST_TOO_LARGE];

/** One send without an answer yet, and whether another to its topic overlapped it. */
interface Sending {
  shared: boolean;
}

/** A producer as the transport uses it once connected: it sends, and closing disconnects it. */
export type SessionProducer = Pick<KafkaProducerLike, 'send' | 'disconnect'>;

/**
 * The idempotent producer of a transport: connected on first use (once, shared by concurrent
 * callers, again after a failed connect), and every send bounded by the publish timeout.
 */
export class KafkaProducerSession {
  readonly #settings: KafkaSettings;
  /** Whether the transport is closed: then nothing connects any more. */
  readonly #isClosed: () => boolean;
  #producer: Promise<SessionProducer> | undefined;
  #connected = false;
  /** The sends without an answer yet, by topic. */
  readonly #sending = new Map<string, Set<Sending>>();

  constructor(settings: KafkaSettings, isClosed: () => boolean) {
    this.#settings = settings;
    this.#isClosed = isClosed;
  }

  /** True once the producer connected, until the transport closes. */
  get isConnected(): boolean {
    return this.#connected;
  }

  /** The producer opened so far, if any: what closing must disconnect. */
  get pending(): Promise<SessionProducer> | undefined {
    return this.#producer;
  }

  markClosed(): void {
    this.#connected = false;
  }

  connected(): Promise<SessionProducer> {
    if (this.#isClosed()) {
      return Promise.reject(
        new TransportClosedError(`Transport '${this.#settings.name}' is closed`),
      );
    }
    this.#producer ??= this.#open();
    return this.#producer;
  }

  /** Sends with the publish timeout; the late outcome of a timed-out send is ignored. */
  async send(producer: SessionProducer, record: KafkaProducerRecord): Promise<void> {
    const { name, timings } = this.#settings;
    let cancel: CancelTimer | undefined;
    const timeout = new Promise<never>((_resolve, reject) => {
      cancel = schedule(systemClock, {
        run: () => {
          reject(
            new PublishTimeoutError(
              `Transport '${name}' got no broker ack for topic '${record.topic}' within ${timings.publishTimeoutMs}ms`,
            ),
          );
        },
        delayMs: timings.publishTimeoutMs,
      });
    });
    try {
      await Promise.race([this.#sendRecord(producer, record), timeout]);
    } finally {
      cancel?.();
    }
  }

  /**
   * Turns a refusal for size into an {@link EventTooLargeError} when it is certainly about this record:
   * the broker checks its limit against a whole batch, so a record batched with others may well fit alone.
   */
  async #sendRecord(producer: SessionProducer, record: KafkaProducerRecord): Promise<void> {
    const { topic } = record;
    const sending: Sending = { shared: false };
    const others = this.#sending.get(topic) ?? new Set();
    this.#sending.set(topic, others);
    others.add(sending);
    if (others.size > 1) {
      for (const each of others) {
        each.shared = true;
      }
    }
    try {
      await producer.send(this.#settings.dialect.record(record));
    } catch (error) {
      if (isTooLarge(error) && this.#wasSentAlone(sending)) {
        throw new EventTooLargeError(
          `Transport '${this.#settings.name}' cannot send to topic '${topic}': ${toErrorInfo(error).message}`,
        );
      }
      throw error;
    } finally {
      others.delete(sending);
      if (others.size === 0) {
        this.#sending.delete(topic);
      }
    }
  }

  /** Whether no other record can have been in the batch. Nobody knows what else an injected producer sends. */
  #wasSentAlone(sending: Sending): boolean {
    const { dialect, injectedProducer } = this.#settings;
    return !dialect.batchesSends || (injectedProducer === undefined && !sending.shared);
  }

  async #open(): Promise<SessionProducer> {
    const { kafka, dialect, injectedProducer } = this.#settings;
    if (injectedProducer !== undefined) {
      this.#connected = true;
      return withoutLifecycle(injectedProducer);
    }
    const producer = kafka!.producer(dialect.producerConfig(this.#settings));
    try {
      await producer.connect();
    } catch (error) {
      this.#producer = undefined;
      throw error;
    }
    this.#connected = !this.#isClosed();
    return producer;
  }
}

/** The application's producer, with a disconnect that leaves it open. */
function withoutLifecycle(producer: KafkaInjectedProducer): SessionProducer {
  return {
    send: (record) => producer.send(record),
    disconnect: () => Promise.resolve(),
  };
}

function isTooLarge(error: unknown): boolean {
  return TOO_LARGE_CODES.includes((error as { code?: unknown } | undefined)?.code);
}
