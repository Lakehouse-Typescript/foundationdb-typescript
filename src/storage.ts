import { createRequire } from "node:module";
import type { DatabaseSync, StatementSync } from "node:sqlite";
import { integer, type KeyRange, type KeyValue } from "./bytes.js";
import type { Batch } from "./batch.js";
import { ErrorCode, FDBError } from "./errors.js";
import { Ranges } from "./ranges.js";
import type { AttemptOptions, CommitResult } from "./driver.js";

export interface OpenOptions {
  /** A local SQLite file. Omit for a private in-memory database. */
  path?: string;
  /** Number of prior committed versions to retain, fixed at creation. */
  historyVersions?: number;
  /** How often to check for changes made by other file handles. */
  watchPollMs?: number;
}

const FORMAT = 0x46444254;
const SCHEMA = `
  CREATE TABLE state (
    id INTEGER PRIMARY KEY CHECK(id=1), head INTEGER NOT NULL, floor INTEGER NOT NULL, retention INTEGER NOT NULL
  ) STRICT;
  CREATE TABLE cells (
    k BLOB NOT NULL, since INTEGER NOT NULL, until INTEGER, v BLOB NOT NULL,
    PRIMARY KEY(k,since)
  ) WITHOUT ROWID, STRICT;
  CREATE UNIQUE INDEX live ON cells(k) WHERE until IS NULL;
  CREATE INDEX retired ON cells(until) WHERE until IS NOT NULL;
  CREATE TABLE conflicts (rev INTEGER NOT NULL, lo BLOB NOT NULL, hi BLOB NOT NULL,
    PRIMARY KEY(rev, lo)
  ) WITHOUT ROWID, STRICT;
  PRAGMA application_id = ${FORMAT};
  PRAGMA user_version = 1;`;

function sqliteCode(error: unknown): number | undefined {
  if (
    error instanceof Error &&
    "errcode" in error &&
    typeof error.errcode === "number"
  ) {
    return error.errcode & 255;
  }
  return undefined;
}

function storageError(error: unknown): never {
  const code = sqliteCode(error);
  if (code === 5 || code === 6) {
    throw new FDBError(ErrorCode.notCommitted, "Database file is busy", {
      cause: error,
    });
  }
  throw error;
}

const OPEN_TIMEOUT_MS = 1000;

function enableWal(db: DatabaseSync): void {
  // Two first openers can both hold read locks when switching to WAL.
  // SQLite can return SQLITE_BUSY immediately on a lock upgrade. Release
  // the statement and let the competing switch finish before retrying.
  const deadline = performance.now() + OPEN_TIMEOUT_MS;
  let pause: Int32Array | undefined;
  for (let delay = 1; ; delay = Math.min(delay * 2, 16)) {
    try {
      db.exec("PRAGMA journal_mode=WAL");
      return;
    } catch (error) {
      if (sqliteCode(error) !== 5 || performance.now() >= deadline) {
        throw error;
      }
      pause ??= new Int32Array(new SharedArrayBuffer(4));
      Atomics.wait(pause, 0, 0, delay);
    }
  }
}

export class Storage {
  readonly #db: DatabaseSync;
  readonly #statements = new Map<string, StatementSync>();

  constructor(options: OpenOptions) {
    const { DatabaseSync } = createRequire(import.meta.url)(
      "node:sqlite",
    ) as typeof import("node:sqlite");
    const path = options.path === undefined ? ":memory:" : options.path;
    if (typeof path !== "string" || !path || path.includes("\0")) {
      throw new TypeError("Expected a database file path");
    }
    const history = integer(
      "historyVersions",
      options.historyVersions ?? 10_000,
      1,
    );
    this.#db = new DatabaseSync(path);
    try {
      this.#db.exec(`PRAGMA busy_timeout=${OPEN_TIMEOUT_MS}`);
      const initialized = () => {
        const app = this.#sql("PRAGMA application_id").get()!.application_id;
        if (
          app === 0n &&
          !this.#sql("SELECT 1 FROM sqlite_master LIMIT 1").get()
        ) {
          return false;
        }
        if (
          app !== BigInt(FORMAT) ||
          this.#sql("PRAGMA user_version").get()!.user_version !== 1n
        ) {
          throw new Error(
            "Expected a foundationdb-typescript database with format version 1",
          );
        }
        if (
          options.historyVersions !== undefined &&
          this.#state().retention !== BigInt(history)
        ) {
          throw new Error(
            "historyVersions differs from the database creation setting",
          );
        }
        return true;
      };
      // Existing WAL databases can open during a write. Recheck an empty
      // database under the writer lock in case another opener created it.
      if (path === ":memory:" || !this.#run(false, initialized)) {
        this.#run(true, () => {
          if (initialized()) {
            return;
          }
          this.#db.exec(SCHEMA);
          this.#sql("INSERT INTO state VALUES (1, 1, 1, ?)").run(history);
        });
      }
      enableWal(this.#db);
      this.#db.exec("PRAGMA synchronous=FULL; PRAGMA busy_timeout=20");
    } catch (error) {
      this.#db.close();
      storageError(error);
    }
  }

  #sql(query: string): StatementSync {
    let statement = this.#statements.get(query);
    if (!statement) {
      statement = this.#db.prepare(query);
      statement.setReadBigInts(true);
      this.#statements.set(query, statement);
    }
    return statement;
  }

  // SQLite transactions are confined to synchronous sections. Application awaits
  // hold a logical version and never hold a file lock.
  #run<T>(write: boolean, body: () => T): T {
    try {
      this.#db.exec(write ? "BEGIN IMMEDIATE" : "BEGIN");
      try {
        const result = body();
        this.#db.exec("COMMIT");
        return result;
      } catch (error) {
        if (this.#db.isTransaction !== false) {
          this.#db.exec("ROLLBACK");
        }
        throw error;
      }
    } catch (error) {
      return storageError(error);
    }
  }

  #state(): { head: bigint; floor: bigint; retention: bigint } {
    return this.#sql(
      "SELECT head, floor, retention FROM state WHERE id=1",
    ).get() as { head: bigint; floor: bigint; retention: bigint };
  }

  read<T>(requested: bigint | undefined, fn: (version: bigint) => T): T {
    return this.#run(false, () => {
      const { head, floor } = this.#state();
      const version = requested ?? head;
      validateVersion(version, head, floor);
      return fn(version);
    });
  }

  get(key: Buffer, version: bigint): Buffer | undefined {
    const row = this.#sql(
      "SELECT v FROM cells WHERE k=? AND since<=? AND (until IS NULL OR until>?) ORDER BY since DESC LIMIT 1",
    ).get(key, version, version);
    return row && Buffer.from(row.v as Uint8Array);
  }

  // Planning describes live storage and adds no read conflicts. SQLite can
  // read blob lengths without copying the values across the JS boundary.
  rangeSize({ begin, end }: KeyRange): number {
    return this.#run(false, () => {
      const row = this.#sql(
        "SELECT coalesce(sum(length(k)+length(v)),0) AS bytes FROM cells INDEXED BY live WHERE k>=? AND k<? AND until IS NULL",
      ).get(begin, end)!;
      return Number(row.bytes);
    });
  }

  splitPoints({ begin, end }: KeyRange, chunkSize: number): Buffer[] {
    return this.#run(false, () => {
      const points = [begin];
      let total = 0;
      const rows = this.#sql(
        "SELECT k,length(k)+length(v) AS bytes FROM cells INDEXED BY live WHERE k>=? AND k<? AND until IS NULL ORDER BY k",
      ).iterate(begin, end);
      for (const row of rows) {
        if (total >= chunkSize) {
          points.push(Buffer.from(row.k as Uint8Array));
          total = 0;
        }
        total += Number(row.bytes);
      }
      points.push(end);
      return points;
    });
  }

  *scan(
    range: KeyRange,
    version: bigint,
    reverse: boolean,
  ): Iterable<KeyValue> {
    // The partial live index keeps current scans independent of retained history.
    const order = reverse ? "DESC" : "ASC";
    const rows =
      version === this.#state().head
        ? this.#sql(
            `SELECT k,v FROM cells INDEXED BY live WHERE k>=? AND k<? AND until IS NULL ORDER BY k ${order}`,
          ).iterate(range.begin, range.end)
        : this.#sql(
            `SELECT k,v FROM cells WHERE k>=? AND k<? AND since<=? AND (until IS NULL OR until>?) ORDER BY k ${order}`,
          ).iterate(range.begin, range.end, version, version);
    for (const row of rows) {
      yield {
        key: Buffer.from(row.k as Uint8Array),
        value: Buffer.from(row.v as Uint8Array),
      };
    }
  }

  changes<T>(
    fn: (
      head: bigint,
      floor: bigint,
      changed: (key: Buffer, since: bigint) => boolean,
    ) => T,
  ): T {
    return this.#run(false, () => {
      const { head, floor } = this.#state();
      const query = this.#sql(
        "SELECT 1 FROM cells WHERE k=? AND (since>? OR until>?) LIMIT 1",
      );
      return fn(head, floor, (key, since) => !!query.get(key, since, since));
    });
  }

  #checkConflicts(readVersion: bigint, reads: Ranges, report: boolean): void {
    const matches = report ? new Ranges() : undefined;
    const message = "Read conflict with a newer transaction";
    for (const row of this.#sql(
      "SELECT lo,hi FROM conflicts WHERE rev>?",
    ).iterate(readVersion)) {
      const write = {
        begin: Buffer.from(row.lo as Uint8Array),
        end: Buffer.from(row.hi as Uint8Array),
      };
      if (!matches) {
        if (reads.intersects(write)) {
          throw new FDBError(ErrorCode.notCommitted, message);
        }
      } else {
        for (const range of reads.overlapping(write)) {
          matches.add(range);
        }
      }
    }
    if (matches?.items.length) {
      throw new FDBError(ErrorCode.notCommitted, message, {
        conflictingRanges: matches.items.map(({ begin, end }) => ({
          begin: Buffer.from(begin),
          end: Buffer.from(end),
        })),
      });
    }
  }

  commit(
    requested: bigint | undefined,
    reads: Ranges,
    writes: Ranges,
    mutations: Batch,
    { sizeLimit, reportConflictingKeys }: AttemptOptions,
  ): CommitResult {
    if (!mutations.log.length && !writes.items.length) {
      return { version: -1n, versionstamp: undefined };
    }
    return this.#run(true, () => {
      const { head, floor, retention } = this.#state();
      const readVersion = requested ?? head;
      validateVersion(readVersion, head, floor);
      if (readVersion < head && reads.items.length) {
        this.#checkConflicts(readVersion, reads, reportConflictingKeys);
      }
      const version = head + 1n;
      const versionstamp = Buffer.alloc(10);
      versionstamp.writeBigUInt64BE(version);
      const batch = mutations.resolve(versionstamp, writes);
      if (batch.size() + reads.size() + writes.size() > sizeLimit) {
        throw new FDBError(
          ErrorCode.transactionTooLarge,
          `Transaction exceeds ${sizeLimit} bytes`,
        );
      }
      for (const { begin, end } of batch.clears.items) {
        this.#sql(
          "UPDATE cells SET until=? WHERE k>=? AND k<? AND until IS NULL",
        ).run(version, begin, end);
      }
      for (const { key } of batch.points.values()) {
        const previous = this.get(key, head);
        const value = batch.value(key, previous);
        if (previous === undefined && value === undefined) {
          continue;
        }
        if (previous && value?.equals(previous)) {
          // A clear followed by a restoring set is invisible to watches.
          if (batch.clears.items.length) {
            this.#sql("UPDATE cells SET until=NULL WHERE k=? AND until=?").run(
              key,
              version,
            );
          }
          continue;
        }
        if (previous) {
          this.#sql("UPDATE cells SET until=? WHERE k=? AND until IS NULL").run(
            version,
            key,
          );
        }
        if (value) {
          this.#sql("INSERT INTO cells (k,since,v) VALUES (?,?,?)").run(
            key,
            version,
            value,
          );
        }
      }
      for (const { begin, end } of writes.items) {
        this.#sql("INSERT INTO conflicts VALUES (?,?,?)").run(
          version,
          begin,
          end,
        );
      }
      const nextFloor = version - retention;
      if (nextFloor > floor) {
        this.#sql("DELETE FROM cells WHERE until<=?").run(nextFloor);
        this.#sql("DELETE FROM conflicts WHERE rev<=?").run(nextFloor);
      }
      this.#sql("UPDATE state SET head=?, floor=? WHERE id=1").run(
        version,
        nextFloor > floor ? nextFloor : floor,
      );
      return { version, versionstamp };
    });
  }
  close(): void {
    this.#db.close();
  }
}

function validateVersion(version: bigint, head: bigint, floor: bigint): void {
  if (version < floor) {
    throw new FDBError(ErrorCode.pastVersion, "Read version has expired");
  }
  if (version > head) {
    throw new FDBError(
      ErrorCode.futureVersion,
      "Read version is in the future",
    );
  }
}
