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
  constructor(
    public readonly code: number,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "FDBError";
  }

  get retryable(): boolean {
    return [
      1007, 1009, 1020, 1021, 1037, 1038, 1039, 1042, 1051, 1078, 1213, 1223,
      1235, 1242,
    ].includes(this.code);
  }

  get maybeCommitted(): boolean {
    return (
      this.code === ErrorCode.commitUnknownResult ||
      this.code === ErrorCode.clusterVersionChanged
    );
  }
}

export function cancelled(): FDBError {
  return new FDBError(ErrorCode.transactionCancelled, "Transaction cancelled");
}

export function timedOut(): FDBError {
  return new FDBError(ErrorCode.transactionTimedOut, "Transaction timed out");
}
