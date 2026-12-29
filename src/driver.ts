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
  #finished = false;
  constructor(private readonly release: () => void) {
    this.promise = new Promise((resolve, reject) => {
      this.#resolve = resolve;
      this.#reject = reject;
    });
    // Failed attempts can be retried before the caller receives a watch.
    this.promise.catch(() => {});
  }
  get finished(): boolean {
    return this.#finished;
  }
  finish(error?: unknown): void {
    if (this.#finished) return;
    this.#finished = true;
    this.release();
    if (error === undefined) this.#resolve();
    else this.#reject(error);
  }
  cancel(): void {
    this.finish(new FDBError(ErrorCode.operationCancelled, "Watch cancelled"));
  }
}

export interface Driver {
  begin(timeout: number, sizeLimit: number): Attempt;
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
  getApproximateSize(): Result<number>;
  setReadVersion(version: bigint): void;
  mutate(mutation: Mutation, conflict: boolean): void;
  addConflict(range: KeyRange, write: boolean): void;
  conflicts(write: boolean): Result<KeyRange[]>;
  watch(key: Buffer): Watch;
  commit(): Result<CommitResult>;
  cancel(): void;
}
