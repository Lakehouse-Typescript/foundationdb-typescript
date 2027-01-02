import {
  END,
  START,
  KeySelector,
  integer,
  keyBytes,
  prefixRange,
  selector,
  type Bytes,
  type KeyBound,
  type KeyRange,
  type KeyValue,
} from "./bytes.js";
import type { Attempt } from "./driver.js";
import { FDBError } from "./errors.js";

export interface RangeOptions {
  /** Zero reads to the end of the range. */
  limit?: number;
  reverse?: boolean;
}
export interface ScanOptions extends RangeOptions {
  batchSize?: number;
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
  /** Current committed storage estimate, independent of transaction writes. */
  getEstimatedRangeSizeBytes(begin?: Bytes, end?: Bytes): Promise<number>;
  /** Ordered boundaries including both endpoints for a nonempty interval. */
  getRangeSplitPoints(
    begin: Bytes,
    end: Bytes,
    chunkSize: number,
  ): Promise<Buffer[]>;
}

export class Reader implements ReadTransaction {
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
      if (!rows.length) {
        return;
      }
      const last = rows[rows.length - 1]!.key;
      if (reverse) {
        stop = KeySelector.firstGreaterOrEqual(last);
      } else {
        start = KeySelector.firstGreaterThan(last);
      }
      yield* rows;
      if (rows.length < limit) {
        return;
      }
      remaining -= rows.length;
    }
  }
  async getReadVersion(): Promise<bigint> {
    return this.active().getReadVersion();
  }
  async getEstimatedRangeSizeBytes(
    begin: Bytes = START,
    end: Bytes = END,
  ): Promise<number> {
    const attempt = this.active();
    const range = interval(begin, end);
    if (range.begin.equals(range.end)) {
      return 0;
    }
    return attempt.getEstimatedRangeSizeBytes(range);
  }
  async getRangeSplitPoints(
    begin: Bytes,
    end: Bytes,
    chunkSize: number,
  ): Promise<Buffer[]> {
    const attempt = this.active();
    const range = interval(begin, end);
    integer("chunkSize", chunkSize, 1, Number.MAX_SAFE_INTEGER);
    if (range.begin.equals(range.end)) {
      return [range.begin];
    }
    return attempt.getRangeSplitPoints(range, chunkSize);
  }
}

export function interval(begin: Bytes, end: Bytes): KeyRange {
  const range = { begin: keyBytes(begin, true), end: keyBytes(end, true) };
  if (range.begin.compare(range.end) > 0) {
    throw new FDBError(2005, "Range begin exceeds end");
  }
  return range;
}
