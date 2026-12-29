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
  type CommitResult,
  type Watch,
} from "./driver.js";
import { cancelled, ErrorCode, FDBError } from "./errors.js";
import { mutationSize, stampRange, type Mutation } from "./mutations.js";
import { contains, rangeSize, Ranges } from "./ranges.js";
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
  begin(_timeout: number, sizeLimit: number): Attempt {
    return new LocalAttempt(this, sizeLimit);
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
      if (!registration.watch.finished) this.#watches.add(registration);
    }
    if (!this.#watches.size) return;
    this.#timer ??= setInterval(() => this.#poll(), this.#interval);
    this.#poll();
  }
  #poll(): void {
    try {
      this.store.changes((head, floor, changed) => {
        for (const entry of this.#watches) {
          if (entry.since < floor)
            entry.watch.finish(
              new FDBError(ErrorCode.pastVersion, "Watch history expired"),
            );
          else if (entry.since < head && changed(entry.key, entry.since))
            entry.watch.finish();
          else entry.since = head;
        }
      });
    } catch (error) {
      if (error instanceof FDBError && error.retryable) return;
      for (const { watch } of this.#watches) watch.finish(error);
    }
  }
  close(): void {
    for (const { watch } of this.#watches) watch.cancel();
    this.store.close();
  }
}

function anchor(sel: KeySelector): Buffer {
  return sel.orEqual && !sel.key.equals(END) ? keyAfter(sel.key) : sel.key;
}

class LocalAttempt implements Attempt {
  #version: bigint | undefined;
  readonly #reads = new Ranges();
  readonly #writes = new Ranges();
  readonly #batch = new Batch();
  readonly #watches: (Registration & { initial: Buffer | undefined })[] = [];

  #size = 0;
  constructor(
    private readonly driver: LocalDriver,
    private readonly sizeLimit: number,
  ) {}
  getApproximateSize(): number {
    return this.#size;
  }

  #read<T>(fn: (version: bigint) => T): T {
    return this.driver.store.read(this.#version, (version) => {
      this.#version = version;
      return fn(version);
    });
  }
  getReadVersion(): bigint {
    return this.#read((version) => version);
  }
  setReadVersion(version: bigint): void {
    if (this.#version !== undefined)
      throw new FDBError(2010, "Read version already set");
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
    return (write ? this.#writes : this.#reads).items.map(({ begin, end }) => ({
      begin: Buffer.from(begin),
      end: Buffer.from(end),
    }));
  }
  get(key: Buffer, snapshot: boolean): Buffer | undefined {
    return this.#read((version) => {
      const value = this.#batch.value(key, this.driver.store.get(key, version));
      if (!snapshot)
        this.addConflict({ begin: key, end: keyAfter(key) }, false);
      return value && Buffer.from(value);
    });
  }
  #rows(
    range: KeyRange,
    version: bigint,
    reverse: boolean,
  ): Iterable<KeyValue> {
    const source = this.driver.store.scan(range, version, reverse);
    return this.#batch.log.length
      ? this.#batch.merge(source, range, reverse)
      : source;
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
      if (--count === 0) return { key: row.key, excess: 0 };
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
        : { begin: pivot, end: key.equals(END) ? END : keyAfter(key) };
      this.#batch.checkReadable(observed);
      if (!snapshot) this.addConflict(observed, false);
      return Buffer.from(key);
    });
  }
  #boundary(
    pivot: Buffer,
    offset: number,
    version: bigint,
    resolveKey: boolean,
  ): Boundary {
    if (offset === 1) return { key: pivot, excess: 0 };
    if (offset < 1) return this.#seek(pivot, 1 - offset, true, version);
    if (resolveKey) return this.#seek(pivot, offset, false, version);
    // Skipping N keys ends immediately after the Nth key. The following
    // key is outside the read and may change without affecting the result.
    const skipped = this.#seek(pivot, offset - 1, false, version);
    return skipped.excess ? skipped : { key: keyAfter(skipped.key), excess: 0 };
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
    if (!ordered && start.offset >= stop.offset) return [];
    return this.#read((version) => {
      const crossed = left.compare(right) > 0;
      const { key: begin, excess: before } = this.#boundary(
        left,
        start.offset,
        version,
        crossed && reverse,
      );
      const { key: end, excess: after } = this.#boundary(
        right,
        stop.offset,
        version,
        crossed && !reverse,
      );
      const result: KeyValue[] = [];
      if (begin.compare(end) < 0) {
        for (const { key, value } of this.#rows(
          { begin, end },
          version,
          reverse,
        )) {
          result.push({ key: Buffer.from(key), value: Buffer.from(value) });
          if (limit && result.length === limit) break;
        }
      }

      // The selector pair forms one read. Start with the two anchors and
      // restrict the unobserved side of a limited scan to the returned rows.
      const full = limit !== 0 && result.length === limit;
      let low = ordered ? left : right;
      let high = ordered ? right : left;
      if (ordered && full) {
        if (reverse && start.offset <= 1) low = right;
        if (!reverse && stop.offset > 0) high = left;
      }
      const pastStart =
        (before < 0 && before < after) || (crossed && !reverse && after < 0);
      // Crossed forward selectors need the actual stop key. Exclude this
      // extra lookup when comparing two offsets beyond the last row.
      const extraLookup = crossed && !reverse && !result.length ? 1 : 0;
      const pastEnd =
        (after > 0 && after > before + extraLookup) ||
        (crossed && reverse && before > 0);
      if (start.offset <= 0 && pastStart && !(reverse && full)) low = START;
      if (stop.offset > 0 && pastEnd && (reverse || !full)) high = END;
      if (result.length) {
        const smallest = result[reverse ? result.length - 1 : 0]!.key;
        const largest = result[reverse ? 0 : result.length - 1]!.key;
        if ((reverse || start.offset <= 0) && smallest.compare(low) < 0)
          low = Buffer.from(smallest);
        if ((!reverse || stop.offset > 0) && largest.compare(high) >= 0)
          high = keyAfter(largest);
      }
      const observed = { begin: low, end: high };
      this.#batch.checkReadable(observed);
      if (!snapshot) this.addConflict(observed, false);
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
    if (conflict && m.type !== "setVersionstampedKey")
      this.addConflict(range, true);
    this.#batch.put(m, this.#version);
    for (const { key, initial, watch } of this.#watches) {
      if (!contains(range, key) || watch.finished) continue;
      const value = m.type === "set" ? m.value : undefined;
      const unknown =
        m.type !== "set" && m.type !== "clear" && m.type !== "clearRange";
      if (unknown || (initial ? !value?.equals(initial) : value !== undefined))
        watch.finish();
    }
  }
  watch(key: Buffer): Watch {
    const initial = this.get(key, false);
    const registration = this.driver.register(key, this.#version!);
    this.#watches.push(Object.assign(registration, { initial }));
    return registration.watch;
  }
  commit(): CommitResult {
    const result = this.driver.store.commit(
      this.#version,
      this.#reads,
      this.#writes,
      this.#batch,
      this.sizeLimit,
    );
    if (result.version >= 0n)
      for (const w of this.#watches) w.since = result.version;
    this.driver.activate(this.#watches);
    return result;
  }
  cancel(): void {
    for (const w of this.#watches) w.watch.finish(cancelled());
  }
}
