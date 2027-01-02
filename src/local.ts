import { Batch } from "./batch.js";
import {
  END,
  START,
  integer,
  keyAfter,
  type KeyRange,
  type KeySelector,
  type KeyValue,
} from "./bytes.js";
import {
  PendingWatch,
  type Driver,
  type Attempt,
  type AttemptOptions,
  type CommitResult,
  type Watch,
} from "./driver.js";
import { ErrorCode, FDBError } from "./errors.js";
import { mutationSize, stampRange, type Mutation } from "./mutations.js";
import { contains, rangeSize, Ranges } from "./ranges.js";
import {
  anchor,
  pendingAnchor,
  observedRange,
  type Anchor,
} from "./selector-conflicts.js";
import { Storage, type OpenOptions } from "./storage.js";

interface Boundary {
  key: Buffer;
  // Unconsumed offsets distinguish selectors that both land on the same sentinel.
  excess: number;
}

interface Registration {
  key: Buffer;
  since: bigint;
  watch: PendingWatch;
}

export class LocalDriver implements Driver {
  readonly store: Storage;
  readonly #interval: number;
  readonly #watches = new Set<Registration>();
  #timer: NodeJS.Timeout | undefined;

  constructor(options: OpenOptions) {
    this.#interval = integer("watchPollMs", options.watchPollMs ?? 25, 1);
    this.store = new Storage(options);
  }
  begin(options: AttemptOptions): Attempt {
    return new LocalAttempt(this, options);
  }
  register(key: Buffer, since: bigint): Registration {
    const watch = new PendingWatch(() => {
      this.#watches.delete(registration);
      if (!this.#watches.size) {
        clearInterval(this.#timer);
        this.#timer = undefined;
      }
    });
    const registration = { key, since, watch };
    return registration;
  }
  activate(watches: Registration[]): void {
    for (const registration of watches) {
      if (!registration.watch.finished) {
        this.#watches.add(registration);
      }
    }
    if (!this.#watches.size) {
      return;
    }
    this.#timer ??= setInterval(() => this.#poll(), this.#interval);
    this.#poll();
  }
  #poll(): void {
    try {
      this.store.changes((head, floor, changed) => {
        for (const entry of this.#watches) {
          if (entry.since < floor) {
            entry.watch.finish(
              new FDBError(ErrorCode.pastVersion, "Watch history expired"),
            );
          } else if (entry.since < head && changed(entry.key, entry.since)) {
            entry.watch.finish();
          } else {
            entry.since = head;
          }
        }
      });
    } catch (error) {
      if (error instanceof FDBError && error.retryable) {
        return;
      }
      for (const { watch } of this.#watches) {
        watch.finish(error);
      }
    }
  }
  close(): void {
    for (const { watch } of this.#watches) {
      watch.cancel();
    }
    this.store.close();
  }
}

class LocalAttempt implements Attempt {
  #version: bigint | undefined;
  #readError: FDBError | undefined;
  readonly #reads = new Ranges();
  readonly #writes = new Ranges();
  readonly #batch = new Batch();
  readonly #watches: (Registration & { initial: Buffer | undefined })[] = [];

  #size = 0;
  constructor(
    private readonly driver: LocalDriver,
    private readonly options: AttemptOptions,
  ) {}
  getApproximateSize(): number {
    return this.#size;
  }
  getEstimatedRangeSizeBytes(range: KeyRange): number {
    return this.driver.store.rangeSize(range);
  }
  getRangeSplitPoints(range: KeyRange, chunkSize: number): Buffer[] {
    return this.driver.store.splitPoints(range, chunkSize);
  }

  #read<T>(fn: (version: bigint) => T): T {
    try {
      return this.driver.store.read(this.#version, (version) => {
        this.#version = version;
        return fn(version);
      });
    } catch (error) {
      // FoundationDB also checks failed reads during commit, even if the
      // callback caught the error and cleared the stamped data afterward.
      if (
        error instanceof FDBError &&
        error.code === ErrorCode.accessedUnreadable
      ) {
        this.#readError = error;
      }
      throw error;
    }
  }
  getReadVersion(): bigint {
    return this.#read((version) => version);
  }
  setReadVersion(version: bigint): void {
    if (this.#version !== undefined) {
      throw new FDBError(2010, "Read version already set");
    }
    this.#version = version;
  }
  addConflict(range: KeyRange, write: boolean): void {
    if (write) {
      this.#size += rangeSize(range);
      this.#writes.add(range);
    } else {
      for (const part of this.#batch.independent.uncovered(range)) {
        this.#size += rangeSize(part);
        this.#reads.add(part);
      }
    }
  }
  conflicts(write: boolean): KeyRange[] {
    let ranges = write ? this.#writes : this.#reads;
    if (write && this.#batch.stampedKeys.length) {
      // The diagnostic range covers possible stamps. Only the resolved key
      // participates in conflict checking at commit.
      ranges = new Ranges();
      for (const range of this.#writes.items) {
        ranges.add(range);
      }
      for (const key of this.#batch.stampedKeys) {
        ranges.add(stampRange(key, this.#version));
      }
    }
    return ranges.items.map(({ begin, end }) => ({
      begin: Buffer.from(begin),
      end: Buffer.from(end),
    }));
  }
  get(key: Buffer, snapshot: boolean): Buffer | undefined {
    return this.#read((version) => {
      const previous = this.driver.store.get(key, version);
      const value = this.#batch.log.length
        ? this.#batch.value(key, previous)
        : previous;
      if (!snapshot) {
        this.addConflict({ begin: key, end: keyAfter(key) }, false);
      }
      return value && value !== previous ? Buffer.from(value) : value;
    });
  }
  *#visibleRows(
    range: KeyRange,
    version: bigint,
    reverse: boolean,
  ): Iterable<KeyValue> {
    // Seek over cleared spans in SQLite. The merge still visits keys written
    // inside those spans after the clear, including dependent atomics.
    for (const gap of this.#batch.clears.uncovered(range, reverse)) {
      yield* this.driver.store.scan(gap, version, reverse);
    }
  }
  #rows(
    range: KeyRange,
    version: bigint,
    reverse: boolean,
  ): Iterable<KeyValue> {
    if (!this.#batch.log.length) {
      return this.driver.store.scan(range, version, reverse);
    }
    const source = this.#visibleRows(range, version, reverse);
    return this.#batch.merge(source, range, reverse);
  }
  #seek(
    pivot: Buffer,
    count: number,
    backward: boolean,
    version: bigint,
  ): Boundary {
    const range = backward
      ? { begin: START, end: pivot }
      : { begin: pivot, end: END };
    for (const row of this.#rows(range, version, backward)) {
      if (--count === 0) {
        return { key: row.key, excess: 0 };
      }
    }
    return backward
      ? { key: START, excess: -count }
      : { key: END, excess: count };
  }
  getKey(sel: KeySelector, snapshot: boolean): Buffer {
    return this.#read((version) => {
      const backward = sel.offset <= 0;
      const pivot = anchor(sel);
      const { key } = this.#seek(
        pivot,
        backward ? 1 - sel.offset : sel.offset,
        backward,
        version,
      );
      const observed = backward
        ? { begin: key, end: pivot }
        : { begin: pivot, end: keyAfter(key) };
      this.#batch.checkReadable(observed);
      if (!snapshot) {
        this.addConflict(observed, false);
      }
      return Buffer.from(key);
    });
  }
  #boundary(
    pivot: Buffer,
    offset: number,
    version: bigint,
    resolveKey: boolean,
  ): Boundary {
    if (offset === 1) {
      return { key: pivot, excess: 0 };
    }
    if (offset < 1) {
      return this.#seek(pivot, 1 - offset, true, version);
    }
    if (resolveKey) {
      return this.#seek(pivot, offset, false, version);
    }
    // Skipping N keys ends immediately after the Nth key. The following
    // key is outside the read and may change without affecting the result.
    const skipped = this.#seek(pivot, offset - 1, false, version);
    return skipped.excess ? skipped : { key: keyAfter(skipped.key), excess: 0 };
  }
  #pageFilled(
    from: Anchor,
    to: Anchor,
    version: bigint,
    limit: number,
  ): boolean {
    if (!limit || to.offset > 0 || from.offset > 0) {
      return false;
    }
    if (this.#batch.clears.intersects({ begin: from.key, end: to.key })) {
      return false;
    }
    // A limited native request includes extra rows to resolve the backward
    // end selector. Individual clears can hide rows that filled that page.
    let count = 0;
    for (const _ of this.driver.store.scan(
      { begin: START, end: from.key },
      version,
      true,
    )) {
      if (++count === 1 - from.offset) {
        break;
      }
    }
    const target = Math.max(limit + 1 - to.offset, 2 - from.offset);
    for (const _ of this.driver.store.scan(
      { begin: from.key, end: to.key },
      version,
      false,
    )) {
      if (++count >= target) {
        return true;
      }
    }
    return false;
  }
  #splitRead(
    start: Anchor,
    stop: Anchor,
    begin: Boundary,
    end: Boundary,
    version: bigint,
    reverse: boolean,
    limit: number,
  ): boolean {
    const from = start.key,
      to = stop.key;
    if (from.compare(to) >= 0) {
      return false;
    }
    if (reverse) {
      if (
        begin.excess < 0 ||
        (begin.excess === 0 &&
          (begin.key.compare(end.key) <= 0 ||
            !this.#seek(begin.key, 1, false, version).excess))
      ) {
        return false;
      }
    } else if (end.key.length > 0) {
      return false;
    }
    const first = this.#seek(
      reverse ? end.key : begin.key,
      1,
      reverse,
      version,
    );
    if (
      first.excess ||
      (reverse ? first.key.compare(from) < 0 : first.key.compare(to) >= 0)
    ) {
      return false;
    }
    const lo = !reverse && first.key.compare(from) > 0 ? first.key : from;
    const hi = reverse && first.key.compare(to) < 0 ? first.key : to;
    if (this.#batch.clears.intersects({ begin: lo, end: hi })) {
      return true;
    }
    if (reverse) {
      return (
        end.key.equals(to) &&
        to.equals(keyAfter(first.key)) &&
        !!this.#batch.independent.at(first.key, false)
      );
    }
    return (
      (!!this.#batch.independent.at(first.key, false) &&
        first.key.compare(from) >= 0) ||
      this.#pageFilled(start, stop, version, limit)
    );
  }
  getRange(
    start: KeySelector,
    stop: KeySelector,
    limit: number,
    reverse: boolean,
    snapshot: boolean,
  ): KeyValue[] {
    const left = anchor(start),
      right = anchor(stop);
    const ordered = left.compare(right) < 0;
    if (!ordered && start.offset >= stop.offset) {
      return [];
    }
    return this.#read((version) => {
      const adjust =
        this.#batch.log.length > 0 &&
        !this.#batch.hasStamps &&
        (start.offset !== 1 || stop.offset !== 1);
      const from = adjust
        ? pendingAnchor(this.#batch, left, start.offset)
        : { key: left, offset: start.offset };
      const to = adjust
        ? pendingAnchor(this.#batch, right, stop.offset)
        : { key: right, offset: stop.offset };
      const crossed = from.key.compare(to.key) > 0 && from.offset < to.offset;
      const lower = this.#boundary(
        left,
        start.offset,
        version,
        crossed && reverse && from.offset !== 1,
      );
      const upper = this.#boundary(
        right,
        stop.offset,
        version,
        crossed && !reverse && to.offset !== 1,
      );
      const { key: begin, excess: before } = lower;
      const { key: end, excess: after } = upper;
      const result: KeyValue[] = [];
      if (begin.compare(end) < 0) {
        for (const { key, value } of this.#rows(
          { begin, end },
          version,
          reverse,
        )) {
          result.push({ key: Buffer.from(key), value: Buffer.from(value) });
          if (limit && result.length === limit) {
            break;
          }
        }
      }

      const split =
        !result.length &&
        adjust &&
        this.#splitRead(from, to, lower, upper, version, reverse, limit);
      const observed = observedRange({
        left,
        right,
        start,
        stop,
        reverse,
        full: limit !== 0 && result.length === limit,
        result,
        before,
        after,
        endAtStart: end.length === 0 && to.offset <= 0,
        crossed,
        split,
      });
      this.#batch.checkReadable(observed);
      if (!snapshot) {
        this.addConflict(observed, false);
      }
      return result;
    });
  }
  mutate(m: Mutation, conflict: boolean): void {
    const range =
      m.type === "setVersionstampedKey"
        ? stampRange(m.key, this.#version)
        : {
            begin: m.key,
            end: m.type === "clearRange" ? m.end : keyAfter(m.key),
          };
    this.#size += m.type === "clear" ? rangeSize(range) : mutationSize(m);
    if (conflict && m.type !== "setVersionstampedKey") {
      this.addConflict(range, true);
    }
    this.#batch.put(m, this.#version);
    for (const { key, initial, watch } of this.#watches) {
      if (!contains(range, key) || watch.finished) {
        continue;
      }
      const value = m.type === "set" ? m.value : undefined;
      const unknown =
        m.type !== "set" && m.type !== "clear" && m.type !== "clearRange";
      if (
        unknown ||
        (initial ? !value?.equals(initial) : value !== undefined)
      ) {
        watch.finish();
      }
    }
  }
  watch(key: Buffer): Watch {
    const initial = this.get(key, false);
    const registration = this.driver.register(key, this.#version!);
    this.#watches.push(Object.assign(registration, { initial }));
    return registration.watch;
  }
  commit(): CommitResult {
    if (this.#readError) {
      throw this.#readError;
    }
    const result = this.driver.store.commit(
      this.#version,
      this.#reads,
      this.#writes,
      this.#batch,
      this.options,
    );
    for (const w of this.#watches) {
      w.initial = undefined;
      if (result.version >= 0n) {
        w.since = result.version;
      }
    }
    if (result.version >= 0n || this.#watches.length) {
      this.driver.activate(this.#watches);
    }
    return result;
  }
  cancel(reason: unknown): void {
    for (const w of this.#watches) {
      w.watch.finish(reason);
    }
  }
}
