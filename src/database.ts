import { setTimeout as sleep } from "node:timers/promises";
import {
  END,
  START,
  KeySelector,
  MAX_TRANSACTION_SIZE,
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

export interface RangeOptions {
  /** Zero reads to the end of the range. */
  limit?: number;
  reverse?: boolean;
}
export interface ScanOptions extends RangeOptions {
  batchSize?: number;
}
export interface TransactionOptions {
  /** Milliseconds across all attempts. Zero disables the deadline. */
  timeoutMs?: number;
  signal?: AbortSignal;
  /** Commit size limit in bytes, including conflict ranges. */
  sizeLimit?: number;
}
export interface RetryOptions extends TransactionOptions {
  /** Maximum retries after the first attempt. Defaults to 10. */
  retryLimit?: number;
  /** Enable only for transactions safe to apply twice. */
  retryUnknownResult?: boolean;
}

export interface ReadTransaction {
  get(key: Bytes): Promise<Buffer | undefined>;
  getKey(bound: KeyBound): Promise<Buffer>;
  getRange(
    begin?: KeyBound,
    end?: KeyBound,
    options?: RangeOptions,
  ): Promise<KeyValue[]>;
  getPrefix(prefix: Bytes, options?: RangeOptions): Promise<KeyValue[]>;
  scan(
    begin?: KeyBound,
    end?: KeyBound,
    options?: ScanOptions,
  ): AsyncIterable<KeyValue>;
  getReadVersion(): Promise<bigint>;
}

class Reader implements ReadTransaction {
  constructor(
    private readonly active: () => Attempt,
    private readonly isSnapshot: boolean,
  ) {}
  async get(key: Bytes): Promise<Buffer | undefined> {
    return this.active().get(keyBytes(key), this.isSnapshot);
  }
  async getKey(bound: KeyBound): Promise<Buffer> {
    return this.active().getKey(selector(bound), this.isSnapshot);
  }
  async getRange(
    begin: KeyBound = START,
    end: KeyBound = END,
    options: RangeOptions = {},
  ): Promise<KeyValue[]> {
    return this.active().getRange(
      selector(begin),
      selector(end),
      integer("limit", options.limit ?? 0),
      options.reverse ?? false,
      this.isSnapshot,
    );
  }
  async getPrefix(
    prefix: Bytes,
    options: RangeOptions = {},
  ): Promise<KeyValue[]> {
    const { begin, end } = prefixRange(prefix);
    return this.getRange(begin, end, options);
  }
  async *scan(
    begin: KeyBound = START,
    end: KeyBound = END,
    options: ScanOptions = {},
  ): AsyncIterable<KeyValue> {
    let remaining = integer("limit", options.limit ?? 0) || Infinity;
    const batchSize = integer("batchSize", options.batchSize ?? 256, 1);
    const reverse = options.reverse ?? false;
    let start = selector(begin),
      stop = selector(end);
    while (remaining > 0) {
      const limit = Math.min(batchSize, remaining);
      const rows = await this.getRange(start, stop, { limit, reverse });
      if (!rows.length) return;
      const last = rows[rows.length - 1]!.key;
      if (reverse) stop = KeySelector.firstGreaterOrEqual(last);
      else start = KeySelector.firstGreaterThan(last);
      yield* rows;
      if (rows.length < limit) return;
      remaining -= rows.length;
    }
  }
  async getReadVersion(): Promise<bigint> {
    return this.active().getReadVersion();
  }
}

function interval(begin: Bytes, end: Bytes): KeyRange {
  const range = { begin: keyBytes(begin, true), end: keyBytes(end, true) };
  if (range.begin.compare(range.end) > 0)
    throw new FDBError(2005, "Range begin exceeds end");
  return range;
}

export class Transaction extends Reader {
  readonly snapshot: ReadTransaction;
  readonly #attempt: Attempt;
  readonly #release: () => void;
  readonly #managed: boolean;
  #finished = false;
  #failure: unknown;
  #skipConflict = false;
  readonly #deadline: number;
  readonly #signal: AbortSignal | undefined;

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
    this.#release = release;
    this.#managed = managed;
    this.#deadline = deadline;
    this.#signal = signal;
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
    if (this.#finished)
      throw this.#failure ?? new FDBError(2017, "Transaction already finished");
    this.#signal?.throwIfAborted();
    if (performance.now() >= this.#deadline) throw timedOut();
    return this.#attempt;
  }
  setReadVersion(version: bigint): void {
    if (
      typeof version !== "bigint" ||
      version < 1n ||
      version > 0x7fff_ffff_ffff_ffffn
    )
      throw new FDBError(2011, "Expected a positive signed 64-bit version");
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
    if (!range.begin.equals(range.end))
      this.#write({ type: "clearRange", key: range.begin, end: range.end });
    else this.#check();
  }
  clearPrefix(prefix: Bytes): void {
    const { begin, end } = prefixRange(prefix);
    this.clearRange(begin, end);
  }
  atomic(operation: AtomicOperation, key: Bytes, operand: Bytes): void {
    if (!Object.hasOwn(mutations, operation))
      throw new TypeError("Unknown atomic operation");
    const k = keyBytes(key),
      value = valueBytes(operand);
    if (operation === "setVersionstampedKey") stampOffset(k);
    if (operation === "setVersionstampedValue") stampOffset(value);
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
    if (this.#managed)
      throw new Error("The transaction callback commits automatically");
    return this.finish();
  }
  /** @internal */
  async finish(): Promise<CommitResult> {
    if (this.#finished)
      throw this.#failure ?? new FDBError(2017, "Transaction already finished");
    try {
      const attempt = this.#check();
      this.#finished = true;
      return await attempt.commit();
    } catch (error) {
      this.#finished = true;
      this.#failure = error;
      this.#attempt.cancel();
      throw error;
    } finally {
      this.#release();
    }
  }
  cancel(): void {
    if (this.#finished) return;
    this.#finished = true;
    this.#failure = cancelled();
    this.#attempt.cancel();
    this.#release();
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

async function runBody<T>(
  body: () => T | Promise<T>,
  until: number,
  signal?: AbortSignal,
): Promise<T> {
  if (!signal && until === Infinity) return body();
  let timer: NodeJS.Timeout | undefined;
  let abort: (() => void) | undefined;
  const stopped = new Promise<never>((_, reject) => {
    if (until !== Infinity)
      timer = setTimeout(
        () => reject(timedOut()),
        Math.ceil(until - performance.now()),
      );
    if (signal) {
      abort = () => reject(signal.reason);
      signal.addEventListener("abort", abort, { once: true });
    }
  });
  try {
    return await Promise.race([stopped, (async () => body())()]);
  } finally {
    clearTimeout(timer);
    if (abort) signal!.removeEventListener("abort", abort);
  }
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
    { signal, sizeLimit }: TransactionOptions,
  ): Transaction {
    if (this.#closed) throw new Error("Database closed");
    signal?.throwIfAborted();
    const remaining = Math.ceil(until - performance.now());
    if (remaining <= 0) throw timedOut();
    const attempt = this.#driver.begin(
      remaining === Infinity ? 0 : remaining,
      integer(
        "sizeLimit",
        sizeLimit ?? MAX_TRANSACTION_SIZE,
        32,
        MAX_TRANSACTION_SIZE,
      ),
    );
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
    const until = deadline(options);
    const retries = integer("retryLimit", options.retryLimit ?? 10);
    for (let i = 0; ; i++) {
      const tx = this.#begin(true, until, options);
      try {
        const result = await runBody(() => body(tx), until, options.signal);
        const commit = await tx.finish();
        return { ...commit, result };
      } catch (error) {
        tx.cancel();
        if (
          !(error instanceof FDBError) ||
          !error.retryable ||
          i >= retries ||
          (error.maybeCommitted && !options.retryUnknownResult)
        )
          throw error;
        const delay = Math.min(250, 2 ** Math.min(i, 8)) * Math.random();
        await sleep(Math.min(delay, until - performance.now()), undefined, {
          signal: options.signal,
        });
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
    return this.transact((tx) => tx.get(key));
  }
  async getKey(bound: KeyBound): Promise<Buffer> {
    return this.transact((tx) => tx.getKey(bound));
  }
  async getRange(
    begin: KeyBound = START,
    end: KeyBound = END,
    options?: RangeOptions,
  ): Promise<KeyValue[]> {
    return this.transact((tx) => tx.getRange(begin, end, options));
  }
  async getPrefix(prefix: Bytes, options?: RangeOptions): Promise<KeyValue[]> {
    return this.transact((tx) => tx.getPrefix(prefix, options));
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
    await this.transact((tx) => tx.set(key, value));
  }
  async clear(key: Bytes): Promise<void> {
    await this.transact((tx) => tx.clear(key));
  }
  async clearRange(begin: Bytes, end: Bytes): Promise<void> {
    await this.transact((tx) => tx.clearRange(begin, end));
  }
  async clearPrefix(prefix: Bytes): Promise<void> {
    await this.transact((tx) => tx.clearPrefix(prefix));
  }
  async atomic(
    operation: AtomicOperation,
    key: Bytes,
    operand: Bytes,
  ): Promise<void> {
    await this.transact((tx) => tx.atomic(operation, key, operand));
  }
  async add(key: Bytes, amount: number | bigint | Uint8Array): Promise<void> {
    await this.transact((tx) => tx.add(key, amount));
  }
  async watch(key: Bytes): Promise<Watch> {
    return this.transact((tx) => tx.watch(key));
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
    if (this.#closed) return;
    this.#closed = true;
    for (const tx of this.#active) tx.cancel();
    this.#driver.close();
  }
  [Symbol.dispose](): void {
    this.close();
  }
}

export function open(options: OpenOptions = {}): Database {
  return Database.open(options);
}
