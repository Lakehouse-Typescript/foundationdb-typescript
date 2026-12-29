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
      if (this.items[mid]!.end.compare(begin) < (adjacent ? 0 : 1))
        lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
  add({ begin, end }: KeyRange): void {
    if (begin.compare(end) >= 0) return;
    const i = this.#first(begin, true);
    let j = i;
    while (j < this.items.length && this.items[j]!.begin.compare(end) <= 0) {
      const old = this.items[j++]!;
      if (old.begin.compare(begin) < 0) begin = old.begin;
      if (old.end.compare(end) > 0) end = old.end;
    }
    this.items.splice(i, j - i, { begin, end });
  }
  size(): number {
    return this.items.reduce((total, r) => total + rangeSize(r), 0);
  }
  intersects(range: KeyRange): boolean {
    const first = this.items[this.#first(range.begin)];
    return first !== undefined && overlaps(first, range);
  }
  *uncovered({ begin, end }: KeyRange): Iterable<KeyRange> {
    for (let i = this.#first(begin); i < this.items.length; i++) {
      const r = this.items[i]!;
      if (r.begin.compare(end) >= 0) break;
      if (r.begin.compare(begin) > 0) yield { begin, end: r.begin };
      begin = r.end;
    }
    if (begin.compare(end) < 0) yield { begin, end };
  }
}
