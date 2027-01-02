import type { KeyRange } from "./bytes.js";

// FoundationDB 7.4 accounts for two string references plus the endpoint bytes.
export function rangeSize(range: KeyRange): number {
  return 24 + range.begin.length + range.end.length;
}

export function overlaps(a: KeyRange, b: KeyRange): boolean {
  return a.begin.compare(b.end) < 0 && b.begin.compare(a.end) < 0;
}

export function contains(range: KeyRange, key: Buffer): boolean {
  return key.compare(range.begin) >= 0 && key.compare(range.end) < 0;
}

/** Sorted disjoint intervals. Adjacent intervals can share a conflict check. */
export class Ranges {
  readonly items: KeyRange[] = [];
  #first(begin: Buffer, adjacent = false): number {
    let lo = 0,
      hi = this.items.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.items[mid]!.end.compare(begin) < (adjacent ? 0 : 1)) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }
  add({ begin, end }: KeyRange): void {
    if (begin.compare(end) >= 0) {
      return;
    }
    const i = this.#first(begin, true);
    let j = i;
    while (j < this.items.length && this.items[j]!.begin.compare(end) <= 0) {
      const old = this.items[j++]!;
      if (old.begin.compare(begin) < 0) {
        begin = old.begin;
      }
      if (old.end.compare(end) > 0) {
        end = old.end;
      }
    }
    this.items.splice(i, j - i, { begin, end });
  }
  size(): number {
    return this.items.reduce((total, r) => total + rangeSize(r), 0);
  }
  remove({ begin, end }: KeyRange): void {
    if (begin.compare(end) >= 0) {
      return;
    }
    const first = this.#first(begin);
    let i = first;
    const remainder: KeyRange[] = [];
    while (i < this.items.length && this.items[i]!.begin.compare(end) < 0) {
      const old = this.items[i++]!;
      if (old.begin.compare(begin) < 0) {
        remainder.push({ begin: old.begin, end: begin });
      }
      if (old.end.compare(end) > 0) {
        remainder.push({ begin: end, end: old.end });
      }
    }
    if (i !== first) {
      this.items.splice(first, i - first, ...remainder);
    }
  }
  intersects(range: KeyRange): boolean {
    if (range.begin.compare(range.end) >= 0) {
      return false;
    }
    const first = this.items[this.#first(range.begin)];
    return first !== undefined && overlaps(first, range);
  }
  at(pivot: Buffer, backward: boolean): KeyRange | undefined {
    const r = this.items[this.#first(pivot, backward)];
    if (r && r.begin.compare(pivot) < (backward ? 0 : 1)) {
      return r;
    }
    return undefined;
  }
  *overlapping(range: KeyRange): Iterable<KeyRange> {
    for (let i = this.#first(range.begin); i < this.items.length; i++) {
      const read = this.items[i]!;
      if (read.begin.compare(range.end) >= 0) {
        break;
      }
      yield read;
    }
  }
  *uncovered({ begin, end }: KeyRange, reverse = false): Iterable<KeyRange> {
    if (reverse) {
      const last = Math.min(this.#first(end), this.items.length - 1);
      for (let i = last; i >= 0; i--) {
        const r = this.items[i]!;
        if (r.begin.compare(end) >= 0) {
          continue;
        }
        if (r.end.compare(begin) <= 0) {
          break;
        }
        if (r.end.compare(end) < 0) {
          yield { begin: r.end, end };
        }
        end = r.begin;
      }
      if (begin.compare(end) < 0) {
        yield { begin, end };
      }
      return;
    }
    for (let i = this.#first(begin); i < this.items.length; i++) {
      const r = this.items[i]!;
      if (r.begin.compare(end) >= 0) {
        break;
      }
      if (r.begin.compare(begin) > 0) {
        yield { begin, end: r.begin };
      }
      begin = r.end;
    }
    if (begin.compare(end) < 0) {
      yield { begin, end };
    }
  }
}
