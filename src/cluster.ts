import { createRequire } from "node:module";
import {
  integer,
  type KeyRange,
  type KeySelector,
  type KeyValue,
} from "./bytes.js";
import { Database } from "./database.js";
import {
  PendingWatch,
  type Attempt,
  type AttemptOptions,
  type CommitResult,
  type Driver,
  type Watch,
} from "./driver.js";
import { CommitMetadataError, ErrorCode, FDBError } from "./errors.js";
import { mutations, type Mutation } from "./mutations.js";

// Keep the optional native peer out of the public declaration graph.
interface NativeTransaction {
  snapshot(): NativeTransaction;
  get(key: Buffer): Promise<Buffer | undefined>;
  getKey(key: unknown): Promise<Buffer | undefined>;
  getRangeAll(
    begin: unknown,
    end: unknown,
    options: { limit: number; reverse: boolean },
  ): Promise<[Buffer, Buffer][]>;
  getReadVersion(): Promise<Buffer>;
  getEstimatedRangeSizeBytes(begin: Buffer, end: Buffer): Promise<number>;
  getRangeSplitPoints(
    begin: Buffer,
    end: Buffer,
    chunkSize: number,
  ): Promise<Buffer[]>;
  getApproximateSize(): Promise<number>;
  setReadVersion(version: Buffer): void;
  setOption(code: number): void;
  clear(key: Buffer): void;
  clearRange(begin: Buffer, end: Buffer): void;
  set(key: Buffer, value: Buffer): void;
  atomicOpNative(code: number, key: Buffer, value: Buffer): void;
  addReadConflictRange(begin: Buffer, end: Buffer): void;
  addWriteConflictRange(begin: Buffer, end: Buffer): void;
  watch(
    key: Buffer,
    opts: { throwAllErrors: boolean },
  ): { promise: Promise<boolean>; cancel(): void };
  getVersionstamp(): { promise: Promise<Buffer> };
  rawCommit(): Promise<void>;
  getCommittedVersion(): Buffer;
  rawCancel(): void;
}
interface Binding {
  setAPIVersion(version: number): void;
  keySelector(key: Buffer, orEqual: boolean, offset: number): unknown;
  open(file?: string): {
    rawCreateTransaction(options: {
      timeout: number;
      size_limit: number;
    }): NativeTransaction;
    close(): void;
  };
}

function nativeError(error: unknown, duringCommit = false): unknown {
  if (
    error instanceof Error &&
    "code" in error &&
    typeof error.code === "number" &&
    (!(error instanceof FDBError) || duringCommit)
  ) {
    return new FDBError(error.code, error.message, {
      cause: error,
      duringCommit,
    });
  }
  return error;
}
function normalize(error: unknown): never {
  throw nativeError(error);
}
function call<T>(fn: () => T): T {
  try {
    return fn();
  } catch (error) {
    return normalize(error);
  }
}

async function readRanges(
  tr: NativeTransaction,
  name: "conflicting_keys" | "read_conflict_range" | "write_conflict_range",
): Promise<KeyRange[]> {
  const prefix = Buffer.from(`\xff\xff/transaction/${name}/`, "latin1");
  const end = Buffer.concat([prefix, Buffer.of(255, 255)]);
  const rows = await call(() =>
    tr.getRangeAll(prefix, end, { limit: 0, reverse: false }),
  ).catch(normalize);
  const ranges: KeyRange[] = [];
  let start: Buffer | undefined;
  for (const [key, value] of rows) {
    const boundary = Buffer.from(key.subarray(prefix.length));
    if (value.toString() === "1") {
      start = boundary;
    } else if (start) {
      ranges.push({ begin: start, end: boundary });
      start = undefined;
    }
  }
  return ranges;
}

async function commit(
  tr: NativeTransaction,
  report: boolean,
): Promise<CommitResult> {
  const stamp = call(() => tr.getVersionstamp()).promise;
  // A read-only or unsuccessful commit can reject the stamp first.
  stamp.catch(() => {});
  try {
    await tr.rawCommit();
  } catch (cause) {
    const error = nativeError(cause, true);
    if (
      report &&
      error instanceof FDBError &&
      error.code === ErrorCode.notCommitted
    ) {
      // Preserve the original retry decision even if diagnostics are unavailable.
      const conflictingRanges = await readRanges(tr, "conflicting_keys").catch(
        () => undefined,
      );
      if (conflictingRanges) {
        throw new FDBError(error.code, error.message, {
          cause: error,
          conflictingRanges,
        });
      }
    }
    throw error;
  }
  // Errors retrieving metadata after success must never replay the writes.
  try {
    const version = tr.getCommittedVersion().readBigInt64BE();
    return { version, versionstamp: version < 0n ? undefined : await stamp };
  } catch (cause) {
    throw new CommitMetadataError(cause);
  }
}

class ClusterDriver implements Driver {
  readonly #db: ReturnType<Binding["open"]>;
  readonly #watches = new Set<PendingWatch>();
  constructor(
    private readonly fdb: Binding,
    file: string | undefined,
    private readonly timeout: number,
  ) {
    this.#db = call(() => fdb.open(file));
  }
  begin({
    timeout,
    sizeLimit,
    reportConflictingKeys,
  }: AttemptOptions): Attempt {
    const tr = call(() =>
      this.#db.rawCreateTransaction({
        timeout: timeout || this.timeout,
        size_limit: sizeLimit,
      }),
    );
    if (reportConflictingKeys) {
      call(() => tr.setOption(712));
    }
    const read = (snapshot: boolean) => (snapshot ? tr.snapshot() : tr);
    const bound = (s: KeySelector) =>
      this.fdb.keySelector(s.key, s.orEqual, s.offset);
    const watches = new Set<PendingWatch>();
    return {
      get: (key, snapshot) =>
        call(() => read(snapshot).get(key)).catch(normalize),
      getKey: async (key, snapshot) =>
        (await call(() => read(snapshot).getKey(bound(key))).catch(
          normalize,
        )) ?? Buffer.alloc(0),
      getRange: async (
        begin: KeySelector,
        end: KeySelector,
        limit: number,
        reverse: boolean,
        snapshot: boolean,
      ): Promise<KeyValue[]> => {
        const rows = await call(() =>
          read(snapshot).getRangeAll(bound(begin), bound(end), {
            limit,
            reverse,
          }),
        ).catch(normalize);
        return rows.map(([key, value]) => ({ key, value }));
      },
      getEstimatedRangeSizeBytes: ({ begin, end }) =>
        call(() => tr.getEstimatedRangeSizeBytes(begin, end)).catch(normalize),
      getRangeSplitPoints: ({ begin, end }, chunkSize) =>
        call(() => tr.getRangeSplitPoints(begin, end, chunkSize)).catch(
          normalize,
        ),
      getApproximateSize: () =>
        call(() => tr.getApproximateSize()).catch(normalize),
      getReadVersion: async () =>
        (
          await call(() => tr.getReadVersion()).catch(normalize)
        ).readBigInt64BE(),
      setReadVersion: (version) =>
        call(() => {
          const data = Buffer.alloc(8);
          data.writeBigInt64BE(version);
          tr.setReadVersion(data);
        }),
      mutate: (m: Mutation, conflict: boolean) =>
        call(() => {
          if (!conflict) {
            tr.setOption(30);
          }
          switch (m.type) {
            case "set":
              tr.set(m.key, m.value);
              break;
            case "clear":
              tr.clear(m.key);
              break;
            case "clearRange":
              tr.clearRange(m.key, m.end);
              break;
            default:
              tr.atomicOpNative(mutations[m.type], m.key, m.value);
          }
        }),
      addConflict: ({ begin, end }: KeyRange, write: boolean) =>
        call(() => {
          if (write) {
            tr.addWriteConflictRange(begin, end);
          } else {
            tr.addReadConflictRange(begin, end);
          }
        }),
      conflicts: (write) =>
        readRanges(tr, write ? "write_conflict_range" : "read_conflict_range"),
      watch: (key) => this.#watch(tr, key, watches),
      commit: () => commit(tr, reportConflictingKeys),
      cancel: (reason) => {
        for (const watch of watches) {
          watch.finish(reason);
        }
        tr.rawCancel();
      },
    };
  }
  #watch(
    tr: NativeTransaction,
    key: Buffer,
    watches: Set<PendingWatch>,
  ): Watch {
    const native = call(() => tr.watch(key, { throwAllErrors: true }));
    let completed = false;
    const watch = new PendingWatch(() => {
      watches.delete(watch);
      this.#watches.delete(watch);
      if (!completed) {
        native.cancel();
      }
    });
    this.#watches.add(watch);
    watches.add(watch);
    native.promise.catch(normalize).then(
      (changed) => {
        completed = true;
        if (changed) {
          watch.finish();
        } else {
          watch.cancel();
        }
      },
      (error) => {
        completed = true;
        watch.finish(error);
      },
    );
    return watch;
  }
  close(): void {
    for (const watch of this.#watches) {
      watch.cancel();
    }
    this.#db.close();
  }
}

export interface ClusterOptions {
  clusterFile?: string;
  /** The native client selects one API version per process. Defaults to 720. */
  apiVersion?: number;
  /** Default timeout per native transaction attempt. Defaults to 5000 ms. */
  timeoutMs?: number;
}

export function openCluster(options: ClusterOptions = {}): Database {
  if (
    !options ||
    typeof options !== "object" ||
    Array.isArray(options) ||
    "path" in options ||
    (options.clusterFile !== undefined &&
      (typeof options.clusterFile !== "string" ||
        !options.clusterFile ||
        options.clusterFile.includes("\0")))
  ) {
    throw new TypeError(
      "Expected openCluster({ clusterFile }) with a cluster file path",
    );
  }
  const api = integer("apiVersion", options.apiVersion ?? 720, 610);
  const timeout = integer("timeoutMs", options.timeoutMs ?? 5000);
  let binding: Binding;
  try {
    binding = createRequire(import.meta.url)("foundationdb") as Binding;
  } catch (cause) {
    throw new Error(
      "Install the optional foundationdb package and the FoundationDB C client to use openCluster()",
      { cause },
    );
  }
  binding.setAPIVersion(api);
  return Database.fromDriver(
    new ClusterDriver(binding, options.clusterFile, timeout),
  );
}
