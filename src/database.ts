import { setTimeout as sleep } from "node:timers/promises";
import { addAbortListener } from "node:events";
import {
  END,
  START,
  MAX_TRANSACTION_SIZE,
  bytes,
  int64,
  integer,
  keyAfter,
  keyBytes,
  prefixRange,
  selector,
  valueBytes,
  type Bytes,
  type KeyBound,
  type KeyRange,
  type KeyValue,
} from "./bytes.js";
import {
  type Attempt,
  type CommitResult,
  type Driver,
  type Watch,
} from "./driver.js";
import { cancelled, FDBError, timedOut } from "./errors.js";
import { LocalDriver } from "./local.js";
import {
  mutations,
  stampOffset,
  type AtomicOperation,
  type Mutation,
} from "./mutations.js";
import type { OpenOptions } from "./storage.js";
import {
  Reader,
  interval,
  type RangeOptions,
  type ScanOptions,
  type ReadTransaction,
} from "./reader.js";
export type { RangeOptions, ScanOptions, ReadTransaction };

export interface TransactionOptions {
  /** Milliseconds across all attempts. Zero disables the deadline. */
  timeoutMs?: number;
  signal?: AbortSignal;
  /** Commit size limit in bytes, including conflict ranges. */
  sizeLimit?: number;
  /** Attach conflicting read ranges to FDBError on a failed commit. */
  reportConflictingKeys?: boolean;
}
export interface RetryOptions extends TransactionOptions {
  /** Maximum retries after the first attempt. Defaults to 10. */
  retryLimit?: number;
  /** Replay retryable unknown outcomes only for idempotent transactions. */
  retryUnknownResult?: boolean;
}

export class Transaction extends Reader {
  readonly snapshot: ReadTransaction;
  readonly #attempt: Attempt;
  readonly #release: () => void;
  readonly #managed: boolean;
  #finished = false;
  #failure: unknown;
  #stopBody: ((reason: unknown) => void) | undefined;
  #skipConflict = false;
  readonly #deadline: number;

  private constructor(
    attempt: Attempt,
    release: () => void,
    managed: boolean,
    deadline: number,
    signal?: AbortSignal,
  ) {
    super(() => this.#check(), false);
    this.snapshot = new Reader(() => this.#check(), true);
    this.#attempt = attempt;
    this.#managed = managed;
    this.#deadline = deadline;
    const timer =
      deadline === Infinity
        ? undefined
        : setTimeout(
            () => this.#cancel(timedOut()),
            Math.ceil(deadline - performance.now()),
          );
    const listener =
      signal && addAbortListener(signal, () => this.#cancel(signal.reason));
    this.#release = () => {
      clearTimeout(timer);
      listener?.[Symbol.dispose]();
      this.#stopBody = undefined;
      release();
    };
  }

  /** @internal */
  static begin(
    attempt: Attempt,
    release: () => void,
    managed: boolean,
    until: number,
    signal?: AbortSignal,
  ): Transaction {
    return new Transaction(attempt, release, managed, until, signal);
  }
  #check(): Attempt {
    if (this.#finished) {
      throw this.#failure ?? new FDBError(2017, "Transaction already finished");
    }
    if (performance.now() >= this.#deadline) {
      const error = timedOut();
      this.#cancel(error);
      throw error;
    }
    return this.#attempt;
  }
  setReadVersion(version: bigint): void {
    if (
      typeof version !== "bigint" ||
      version < 1n ||
      version > 0x7fff_ffff_ffff_ffffn
    ) {
      throw new FDBError(2011, "Expected a positive signed 64-bit version");
    }
    this.#check().setReadVersion(version);
  }
  #write(m: Mutation): void {
    const attempt = this.#check();
    attempt.mutate(m, !this.#skipConflict);
    this.#skipConflict = false;
  }
  set(key: Bytes, value: Bytes): void {
    this.#write({ type: "set", key: keyBytes(key), value: valueBytes(value) });
  }
  clear(key: Bytes): void {
    this.#write({ type: "clear", key: keyBytes(key) });
  }
  clearRange(begin: Bytes, end: Bytes): void {
    const range = interval(begin, end);
    if (!range.begin.equals(range.end)) {
      this.#write({ type: "clearRange", key: range.begin, end: range.end });
    } else {
      this.#check();
    }
  }
  clearPrefix(prefix: Bytes): void {
    const { begin, end } = prefixRange(prefix);
    this.clearRange(begin, end);
  }
  atomic(operation: AtomicOperation, key: Bytes, operand: Bytes): void {
    if (!Object.hasOwn(mutations, operation)) {
      throw new TypeError("Unknown atomic operation");
    }
    const k = keyBytes(key),
      value = valueBytes(operand);
    if (operation === "setVersionstampedKey") {
      stampOffset(k);
    }
    if (operation === "setVersionstampedValue") {
      stampOffset(value);
    }
    this.#write({ type: operation, key: k, value });
  }
  add(key: Bytes, amount: number | bigint | Uint8Array): void {
    this.atomic(
      "add",
      key,
      amount instanceof Uint8Array ? amount : int64(amount),
    );
  }
  setVersionstampedKey(key: Uint8Array, value: Bytes): void {
    this.atomic("setVersionstampedKey", key, value);
  }
  setVersionstampedValue(key: Bytes, value: Uint8Array): void {
    this.atomic("setVersionstampedValue", key, value);
  }

  #conflict(range: KeyRange, write: boolean): void {
    this.#check().addConflict(range, write);
  }
  addReadConflictRange(begin: Bytes, end: Bytes): void {
    this.#conflict(interval(begin, end), false);
  }
  addWriteConflictRange(begin: Bytes, end: Bytes): void {
    this.#conflict(interval(begin, end), true);
  }
  addReadConflictKey(key: Bytes): void {
    const begin = keyBytes(key);
    this.#conflict({ begin, end: keyAfter(begin) }, false);
  }
  addWriteConflictKey(key: Bytes): void {
    const begin = keyBytes(key);
    this.#conflict({ begin, end: keyAfter(begin) }, true);
  }
  async getApproximateSize(): Promise<number> {
    return this.#check().getApproximateSize();
  }
  async getReadConflictRanges(): Promise<KeyRange[]> {
    return this.#check().conflicts(false);
  }
  async getWriteConflictRanges(): Promise<KeyRange[]> {
    return this.#check().conflicts(true);
  }

  /** Suppress the implicit write conflict range for just the next mutation. */
  nextWriteNoWriteConflictRange(): void {
    this.#check();
    this.#skipConflict = true;
  }
  watch(key: Bytes): Watch {
    return this.#check().watch(keyBytes(key));
  }
  async commit(): Promise<CommitResult> {
    if (this.#managed) {
      throw new Error("The transaction callback commits automatically");
    }
    return this.finish();
  }
  /** @internal */
  run<T>(body: (tx: Transaction) => T | Promise<T>): Promise<T> {
    // Closing a database or cancelling the transaction also interrupts a
    // callback waiting on work outside the database.
    return new Promise<T>((resolve, reject) => {
      this.#stopBody = reject;
      Promise.resolve(body(this)).then(resolve, reject);
    });
  }
  /** @internal */
  async finish(): Promise<CommitResult> {
    const attempt = this.#check();
    this.#finished = true;
    try {
      return await attempt.commit();
    } catch (error) {
      this.#failure = error;
      this.#attempt.cancel(error);
      throw error;
    } finally {
      this.#release();
    }
  }
  cancel(): void {
    this.#cancel(cancelled());
  }
  #cancel(reason: unknown): void {
    if (this.#finished) {
      return;
    }
    this.#finished = true;
    this.#failure = reason;
    this.#stopBody?.(reason);
    this.#release();
    this.#attempt.cancel(reason);
  }
  [Symbol.dispose](): void {
    this.cancel();
  }
}

export interface TransactionResult<T> extends CommitResult {
  readonly result: T;
}

function deadline(options: TransactionOptions): number {
  const timeout = integer("timeoutMs", options.timeoutMs ?? 0);
  return timeout ? performance.now() + timeout : Infinity;
}

// Database helpers may retry after the caller reuses its buffers.
function capture(input: Bytes): Bytes {
  return typeof input === "string" ? input : bytes(input);
}

export class Database {
  readonly #driver: Driver;
  readonly #active = new Set<Transaction>();
  #closed = false;

  private constructor(driver: Driver) {
    this.#driver = driver;
  }
  /** @internal */
  static fromDriver(driver: Driver): Database {
    return new Database(driver);
  }

  static open(options: OpenOptions = {}): Database {
    if (
      !options ||
      typeof options !== "object" ||
      Array.isArray(options) ||
      "clusterFile" in options
    ) {
      throw new TypeError(
        "Use open({ path }) for files or openCluster({ clusterFile }) for a cluster",
      );
    }
    return new Database(new LocalDriver(options));
  }
  #begin(
    managed: boolean,
    until: number,
    { signal, sizeLimit, reportConflictingKeys = false }: TransactionOptions,
  ): Transaction {
    if (this.#closed) {
      throw new Error("Database closed");
    }
    signal?.throwIfAborted();
    const remaining = Math.ceil(until - performance.now());
    if (remaining <= 0) {
      throw timedOut();
    }
    if (typeof reportConflictingKeys !== "boolean") {
      throw new TypeError("Expected a boolean for reportConflictingKeys");
    }
    const attempt = this.#driver.begin({
      reportConflictingKeys,
      timeout: remaining === Infinity ? 0 : remaining,
      sizeLimit: integer(
        "sizeLimit",
        sizeLimit ?? MAX_TRANSACTION_SIZE,
        32,
        MAX_TRANSACTION_SIZE,
      ),
    });
    const tx = Transaction.begin(
      attempt,
      () => this.#active.delete(tx),
      managed,
      until,
      signal,
    );
    this.#active.add(tx);
    return tx;
  }
  createTransaction(options: TransactionOptions = {}): Transaction {
    return this.#begin(false, deadline(options), options);
  }

  async transactWithVersion<T>(
    body: (tx: Transaction) => T | Promise<T>,
    options: RetryOptions = {},
  ): Promise<TransactionResult<T>> {
    options = { ...options };
    const until = deadline(options);
    const retries = integer("retryLimit", options.retryLimit ?? 10);
    if (
      options.retryUnknownResult !== undefined &&
      typeof options.retryUnknownResult !== "boolean"
    ) {
      throw new TypeError("Expected a boolean for retryUnknownResult");
    }
    for (let i = 0; ; i++) {
      const tx = this.#begin(true, until, options);
      try {
        const result = await tx.run(body);
        const commit = await tx.finish();
        return { ...commit, result };
      } catch (error) {
        tx.cancel();
        if (
          !(error instanceof FDBError) ||
          !error.retryable ||
          i >= retries ||
          (error.commitOutcome === "unknown" && !options.retryUnknownResult)
        ) {
          throw error;
        }
        const delay = Math.min(250, 2 ** Math.min(i, 8)) * Math.random();
        try {
          await sleep(Math.min(delay, until - performance.now()), undefined, {
            signal: options.signal,
          });
        } catch (reason) {
          options.signal?.throwIfAborted();
          throw reason;
        }
      }
    }
  }
  async transact<T>(
    body: (tx: Transaction) => T | Promise<T>,
    options?: RetryOptions,
  ): Promise<T> {
    return (await this.transactWithVersion(body, options)).result;
  }
  async get(key: Bytes): Promise<Buffer | undefined> {
    const k = capture(key);
    return this.transact((tx) => tx.get(k));
  }
  async getKey(bound: KeyBound): Promise<Buffer> {
    const key = selector(bound);
    return this.transact((tx) => tx.getKey(key));
  }
  async getRange(
    begin: KeyBound = START,
    end: KeyBound = END,
    options?: RangeOptions,
  ): Promise<KeyValue[]> {
    const start = selector(begin),
      stop = selector(end);
    const settings = { ...options };
    return this.transact((tx) => tx.getRange(start, stop, settings));
  }
  async getPrefix(prefix: Bytes, options?: RangeOptions): Promise<KeyValue[]> {
    const { begin, end } = prefixRange(prefix);
    return this.getRange(begin, end, options);
  }
  async getEstimatedRangeSizeBytes(
    begin: Bytes = START,
    end: Bytes = END,
  ): Promise<number> {
    const range = interval(begin, end);
    return this.transact((tx) =>
      tx.getEstimatedRangeSizeBytes(range.begin, range.end),
    );
  }
  async getRangeSplitPoints(
    begin: Bytes,
    end: Bytes,
    chunkSize: number,
  ): Promise<Buffer[]> {
    const range = interval(begin, end);
    return this.transact((tx) =>
      tx.getRangeSplitPoints(range.begin, range.end, chunkSize),
    );
  }
  async *scan(
    begin: KeyBound = START,
    end: KeyBound = END,
    options?: ScanOptions,
  ): AsyncIterable<KeyValue> {
    const tx = this.createTransaction();
    try {
      yield* tx.scan(begin, end, options);
    } finally {
      tx.cancel();
    }
  }
  async set(key: Bytes, value: Bytes): Promise<void> {
    const k = capture(key),
      v = capture(value);
    await this.transact((tx) => tx.set(k, v));
  }
  async clear(key: Bytes): Promise<void> {
    const k = capture(key);
    await this.transact((tx) => tx.clear(k));
  }
  async clearRange(begin: Bytes, end: Bytes): Promise<void> {
    const range = interval(begin, end);
    await this.transact((tx) => tx.clearRange(range.begin, range.end));
  }
  async clearPrefix(prefix: Bytes): Promise<void> {
    const { begin, end } = prefixRange(prefix);
    await this.clearRange(begin, end);
  }
  async atomic(
    operation: AtomicOperation,
    key: Bytes,
    operand: Bytes,
  ): Promise<void> {
    const k = capture(key),
      value = capture(operand);
    await this.transact((tx) => tx.atomic(operation, k, value));
  }
  async add(key: Bytes, amount: number | bigint | Uint8Array): Promise<void> {
    await this.atomic(
      "add",
      key,
      amount instanceof Uint8Array ? amount : int64(amount),
    );
  }
  async watch(key: Bytes): Promise<Watch> {
    const captured = keyBytes(key);
    return this.transact((tx) => tx.watch(captured));
  }
  /** Write and watch subsequent changes in the same transaction. */
  async setAndWatch(key: Bytes, value: Bytes): Promise<Watch> {
    const k = keyBytes(key);
    const v = valueBytes(value);
    return this.transact((tx) => {
      tx.set(k, v);
      return tx.watch(k);
    });
  }
  /** Clear and watch for the next value in the same transaction. */
  async clearAndWatch(key: Bytes): Promise<Watch> {
    const k = keyBytes(key);
    return this.transact((tx) => {
      tx.clear(k);
      return tx.watch(k);
    });
  }
  async getAndWatch(
    key: Bytes,
  ): Promise<{ value: Buffer | undefined; watch: Watch }> {
    const captured = keyBytes(key);
    return this.transact(async (tx) => ({
      value: await tx.get(captured),
      watch: tx.watch(captured),
    }));
  }
  close(): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    for (const tx of this.#active) {
      tx.cancel();
    }
    this.#driver.close();
  }
  [Symbol.dispose](): void {
    this.close();
  }
}

export function open(options: OpenOptions = {}): Database {
  return Database.open(options);
}
