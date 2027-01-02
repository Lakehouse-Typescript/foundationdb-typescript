import type { KeyRange, KeySelector, KeyValue } from "./bytes.js";
import type { Mutation } from "./mutations.js";
import { ErrorCode, FDBError } from "./errors.js";

export interface CommitResult {
  /** Read-only transactions have version -1n. */
  readonly version: bigint;
  readonly versionstamp: Buffer | undefined;
}
export interface Watch {
  readonly promise: Promise<void>;
  cancel(): void;
}

export class PendingWatch implements Watch {
  readonly promise: Promise<void>;
  #resolve!: () => void;
  #reject!: (err: unknown) => void;
  #release: (() => void) | undefined;
  constructor(release: () => void) {
    this.#release = release;
    this.promise = new Promise((resolve, reject) => {
      this.#resolve = resolve;
      this.#reject = reject;
    });
    // Failed attempts can be retried before the caller receives a watch.
    this.promise.catch(() => {});
  }
  get finished(): boolean {
    return this.#release === undefined;
  }
  finish(error?: unknown): void {
    const release = this.#release;
    if (!release) {
      return;
    }
    this.#release = undefined;
    release();
    if (error === undefined) {
      this.#resolve();
    } else {
      this.#reject(error);
    }
  }
  cancel(): void {
    this.finish(new FDBError(ErrorCode.operationCancelled, "Watch cancelled"));
  }
}

export interface AttemptOptions {
  timeout: number;
  sizeLimit: number;
  reportConflictingKeys: boolean;
}
export interface Driver {
  begin(options: AttemptOptions): Attempt;
  close(): void;
}
type Result<T> = T | Promise<T>;

export interface Attempt {
  get(key: Buffer, snapshot: boolean): Result<Buffer | undefined>;
  getKey(selector: KeySelector, snapshot: boolean): Result<Buffer>;
  getRange(
    begin: KeySelector,
    end: KeySelector,
    limit: number,
    reverse: boolean,
    snapshot: boolean,
  ): Result<KeyValue[]>;
  getReadVersion(): Result<bigint>;
  getEstimatedRangeSizeBytes(range: KeyRange): Result<number>;
  getRangeSplitPoints(range: KeyRange, chunkSize: number): Result<Buffer[]>;
  getApproximateSize(): Result<number>;
  setReadVersion(version: bigint): void;
  mutate(mutation: Mutation, conflict: boolean): void;
  addConflict(range: KeyRange, write: boolean): void;
  conflicts(write: boolean): Result<KeyRange[]>;
  watch(key: Buffer): Watch;
  commit(): Result<CommitResult>;
  cancel(reason: unknown): void;
}
