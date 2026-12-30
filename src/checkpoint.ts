import { int64, keyBytes, readInt64, type Bytes } from "./bytes.js";
import type { Database, RetryOptions, Transaction } from "./database.js";

/** A contiguous slice of a stream with stable zero-based positions. */
export interface InputPage<T> {
  /** A dedicated key storing the next position as a little-endian signed integer. */
  readonly checkpoint: Bytes;
  /** Position of the first row in this page. */
  readonly start: bigint;
  readonly rows: readonly T[];
}

export interface PageResult {
  /** Next position to consume, including progress made by competing callers. */
  readonly next: bigint;
  /** Rows handled by the final successful transaction attempt. */
  readonly applied: number;
}

export class PageGapError extends RangeError {
  constructor(
    readonly expected: bigint,
    readonly received: bigint,
  ) {
    super(
      `Expected position ${expected}, received a page starting at ${received}`,
    );
    this.name = "PageGapError";
  }
}

/**
 * Apply a page's unseen suffix and advance its checkpoint in one transaction.
 * The callback can run again on conflicts. Keep its effects inside the transaction
 * and use one checkpoint per immutable sequence, starting at position zero.
 */
export async function applyPage<T>(
  db: Database,
  { checkpoint, start, rows }: InputPage<T>,
  apply: (
    tx: Transaction,
    suffix: readonly T[],
    position: bigint,
  ) => void | Promise<void>,
  options?: RetryOptions,
): Promise<PageResult> {
  const key = keyBytes(checkpoint);
  if (typeof start !== "bigint" || start < 0n) {
    throw new RangeError("Expected a nonnegative bigint position");
  }
  if (!Array.isArray(rows)) {
    throw new TypeError("Expected a page of rows");
  }
  const end = start + BigInt(rows.length);
  const encoded = int64(end);
  const page: readonly T[] = rows.slice();
  return db.transact(async (tx) => {
    const previous = await tx.get(key);
    const next = previous === undefined ? 0n : readInt64(previous);
    if (next < 0n) {
      throw new RangeError("Expected a nonnegative checkpoint");
    }
    if (start > next) {
      throw new PageGapError(next, start);
    }
    if (next >= end) {
      return { next, applied: 0 };
    }

    // The overlap is bounded by page.length, even for offsets beyond 2^53.
    const skip = Number(next - start);
    await apply(tx, page.slice(skip), next);
    tx.set(key, encoded);
    return { next: end, applied: page.length - skip };
  }, options);
}
