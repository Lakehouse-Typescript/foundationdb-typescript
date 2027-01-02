import { keyAfter, type KeyRange, type KeyValue } from "./bytes.js";
import { FDBError, ErrorCode } from "./errors.js";
import {
  applyAtomic,
  mutationSize,
  stampRange,
  substitute,
  type Mutation,
} from "./mutations.js";
import { contains, Ranges } from "./ranges.js";

type Point = Exclude<Mutation, { type: "clearRange" }>;
type Chain = { key: Buffer; operations: Point[] };

function lowerBound(keys: readonly Buffer[], bound: Buffer): number {
  let lo = 0,
    hi = keys.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (keys[mid]!.compare(bound) < 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/** Keep reads cheap while retaining dependent atomic operations for commit-time evaluation. */
export class Batch {
  readonly points = new Map<string, Chain>();
  readonly clears = new Ranges();
  readonly independent = new Ranges();
  readonly unreadable = new Ranges();
  readonly stampedKeys: Buffer[] = [];
  readonly log: Mutation[] = [];
  #ordered: Buffer[] | undefined;
  hasStamps = false;

  put(m: Mutation, readVersion?: bigint): void {
    this.log.push(m);
    if (
      m.type === "setVersionstampedValue" ||
      m.type === "setVersionstampedKey"
    ) {
      this.hasStamps = true;
    }
    if (m.type === "setVersionstampedKey") {
      this.stampedKeys.push(m.key);
      this.unreadable.add(stampRange(m.key, readVersion));
      return;
    }
    const range = {
      begin: m.key,
      end: m.type === "clearRange" ? m.end : keyAfter(m.key),
    };
    if (m.type === "setVersionstampedValue") {
      // Only a clear makes the key readable again before commit.
      this.unreadable.add(range);
    } else if (m.type === "clear" || m.type === "clearRange") {
      this.unreadable.remove(range);
    }
    if (m.type === "clearRange") {
      this.clears.add(range);
      this.independent.add(range);
      for (const [id, point] of this.points) {
        if (contains(range, point.key)) {
          this.points.delete(id);
          this.#ordered = undefined;
        }
      }
      return;
    }
    const id = m.key.toString("hex");
    if (this.#ordered && !this.points.has(id)) {
      this.#ordered = undefined;
    }
    if (
      m.type === "set" ||
      m.type === "clear" ||
      m.type === "setVersionstampedValue"
    ) {
      this.independent.add(range);
      this.points.set(id, { key: m.key, operations: [m] });
    } else {
      const point = this.points.get(id);
      if (point) {
        point.operations.push(m);
      } else {
        this.points.set(id, { key: m.key, operations: [m] });
      }
    }
  }

  size(): number {
    let bytes = 0;
    for (const { begin, end } of this.clears.items) {
      bytes += mutationSize({ type: "clearRange", key: begin, end });
    }
    for (const point of this.points.values()) {
      for (const op of point.operations) {
        bytes += mutationSize(op);
      }
    }
    return bytes;
  }

  resolve(stamp: Buffer, writes: Ranges): Batch {
    if (!this.hasStamps) {
      return this;
    }
    const batch = new Batch();
    for (const m of this.log) {
      if (m.type === "setVersionstampedKey") {
        const key = substitute(m.key, stamp);
        writes.add({ begin: key, end: keyAfter(key) });
        batch.put({ type: "set", key, value: m.value });
      } else if (m.type === "setVersionstampedValue") {
        batch.put({
          type: "set",
          key: m.key,
          value: substitute(m.value, stamp),
        });
      } else {
        batch.put(m);
      }
    }
    return batch;
  }

  checkReadable(range: KeyRange): void {
    if (this.unreadable.intersects(range)) {
      throw unreadable();
    }
  }

  value(key: Buffer, previous: Buffer | undefined): Buffer | undefined {
    const range = { begin: key, end: keyAfter(key) };
    this.checkReadable(range);
    let result = this.clears.intersects(range) ? undefined : previous;
    const point = this.points.get(key.toString("hex"));
    if (!point) {
      return result;
    }
    for (const op of point.operations) {
      if (op.type === "clear") {
        result = undefined;
      } else if (op.type === "set") {
        result = op.value;
      } else if (op.type === "setVersionstampedValue") {
        throw unreadable();
      } else {
        result = applyAtomic(op.type, result, op.value);
      }
    }
    return result;
  }

  *merge(
    source: Iterable<KeyValue>,
    range: KeyRange,
    reverse: boolean,
  ): Iterable<KeyValue> {
    // Each page seeks into the same key order. Values still come from live
    // mutation chains, including updates between pages of a scan.
    const pending = (this.#ordered ??= Array.from(
      this.points.values(),
      (p) => p.key,
    ).sort(Buffer.compare));
    const first = lowerBound(pending, range.begin);
    const end = lowerBound(pending, range.end);
    const direction = reverse ? -1 : 1;
    let i = reverse ? end - 1 : first;
    const stop = reverse ? first - 1 : end;
    for (const row of source) {
      while (i !== stop && pending[i]!.compare(row.key) * direction < 0) {
        const key = pending[i]!;
        i += direction;
        const value = this.value(key, undefined);
        if (value !== undefined) {
          yield { key, value };
        }
      }
      if (i !== stop && pending[i]!.equals(row.key)) {
        i += direction;
      } else if (!this.unreadable.items.length) {
        yield row;
        continue;
      }
      const value = this.value(row.key, row.value);
      if (value !== undefined) {
        yield { key: row.key, value };
      }
    }
    while (i !== stop) {
      const key = pending[i]!;
      i += direction;
      const value = this.value(key, undefined);
      if (value !== undefined) {
        yield { key, value };
      }
    }
  }
}

function unreadable(): FDBError {
  return new FDBError(
    ErrorCode.accessedUnreadable,
    "Versionstamped data becomes readable after commit",
  );
}
