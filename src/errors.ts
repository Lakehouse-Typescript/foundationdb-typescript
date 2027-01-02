import type { KeyRange } from "./bytes.js";

/** FoundationDB error numbers used by both transaction backends. */
export const ErrorCode = {
  pastVersion: 1007,
  futureVersion: 1009,
  notCommitted: 1020,
  commitUnknownResult: 1021,
  transactionCancelled: 1025,
  transactionTimedOut: 1031,
  tooManyWatches: 1032,
  clusterVersionChanged: 1039,
  operationCancelled: 1101,
  keyOutsideLegalRange: 2004,
  accessedUnreadable: 1036,
  transactionTooLarge: 2101,
  keyTooLarge: 2102,
  valueTooLarge: 2103,
} as const;

export class FDBError extends Error {
  /** Outcome of this attempt. An unknown result requires reconciliation. */
  readonly commitOutcome: "not_committed" | "unknown";
  /** Read intervals reported by a conflicting commit when requested. */
  readonly conflictingRanges?: readonly KeyRange[];
  constructor(
    public readonly code: number,
    message: string,
    options?: ErrorOptions & {
      conflictingRanges?: readonly KeyRange[];
      duringCommit?: boolean;
    },
  ) {
    super(message, options);
    this.name = "FDBError";
    // A native deadline can expire after the cluster accepted the writes.
    const interrupted =
      code === ErrorCode.transactionTimedOut ||
      code === ErrorCode.operationCancelled ||
      code === ErrorCode.transactionCancelled;
    this.commitOutcome =
      code === ErrorCode.commitUnknownResult ||
      code === ErrorCode.clusterVersionChanged ||
      (options?.duringCommit && interrupted)
        ? "unknown"
        : "not_committed";
    if (options?.conflictingRanges) {
      this.conflictingRanges = options.conflictingRanges;
    }
  }

  get retryable(): boolean {
    return [
      1007, 1009, 1020, 1021, 1037, 1038, 1039, 1042, 1051, 1078, 1213, 1223,
      1235, 1242,
    ].includes(this.code);
  }

  get maybeCommitted(): boolean {
    return this.commitOutcome === "unknown";
  }
}

/** The cluster confirmed the commit before reading its version metadata failed. */
export class CommitMetadataError extends Error {
  readonly commitOutcome = "committed";
  constructor(cause: unknown) {
    super("Commit succeeded but its version metadata was unavailable", {
      cause,
    });
    this.name = "CommitMetadataError";
  }
}

export type CommitOutcome =
  FDBError["commitOutcome"] | CommitMetadataError["commitOutcome"];

export function cancelled(): FDBError {
  return new FDBError(ErrorCode.transactionCancelled, "Transaction cancelled");
}

export function timedOut(): FDBError {
  return new FDBError(ErrorCode.transactionTimedOut, "Transaction timed out");
}
