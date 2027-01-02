import { bytes, keyBytes, type Bytes } from "./bytes.js";
import type { Database, RetryOptions, Transaction } from "./database.js";

export interface ReceiptResult {
  /** The bytes recorded by the winning transaction. A void result stores zero bytes. */
  readonly result: Buffer;
  /** The final attempt found an existing receipt and skipped the callback. */
  readonly replayed: boolean;
}

/**
 * Commit writes and their result together under a dedicated operation key.
 * Repeat with the same key and inputs after an uncertain outcome. Keep the
 * receipt for the full replay window and all callback effects inside tx.
 */
export async function transactOnce(
  db: Database,
  receipt: Bytes,
  body: (tx: Transaction) => Bytes | void | Promise<Bytes | void>,
  options?: RetryOptions,
): Promise<ReceiptResult> {
  const key = keyBytes(receipt);
  return db.transact(async (tx) => {
    const stored = await tx.get(key);
    if (stored !== undefined) {
      return { result: stored, replayed: true };
    }

    const value = await body(tx);
    const result = value === undefined ? Buffer.alloc(0) : bytes(value);
    // Protect the receipt even if the callback suppressed its next write conflict.
    tx.addWriteConflictKey(key);
    tx.set(key, result);
    return { result, replayed: false };
  }, options);
}
