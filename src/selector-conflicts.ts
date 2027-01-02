import type { Batch } from "./batch.js";
import {
  START,
  END,
  keyAfter,
  type KeySelector,
  type KeyRange,
  type KeyValue,
} from "./bytes.js";

export function anchor(sel: KeySelector): Buffer {
  // Conflict ranges can include the upper sentinel and end at ff 00.
  return sel.orEqual ? keyAfter(sel.key) : sel.key;
}

export interface Anchor {
  key: Buffer;
  offset: number;
}

// Resolve as much of each selector as the local write set determines.
// The remaining anchors decide whether a lookup crosses the other bound.
export function pendingAnchor(
  batch: Batch,
  pivot: Buffer,
  offset: number,
): Anchor {
  const backward = offset <= 0;
  const known = batch.independent.at(pivot, backward);
  if (!known) {
    return { key: pivot, offset };
  }
  const range = backward
    ? { begin: known.begin, end: pivot }
    : { begin: pivot, end: known.end };
  for (const { key } of batch.merge([], range, backward)) {
    if (backward) {
      if (++offset === 1) {
        return { key, offset };
      }
    } else {
      if (offset === 1) {
        return { key, offset };
      }
      offset--;
    }
  }
  return { key: backward ? known.begin : known.end, offset };
}

interface RangeRead {
  left: Buffer;
  right: Buffer;
  start: KeySelector;
  stop: KeySelector;
  reverse: boolean;
  full: boolean;
  before: number;
  after: number;
  endAtStart: boolean;
  crossed: boolean;
  split: boolean;
  result: KeyValue[];
}

function pastEdges({
  before,
  after,
  endAtStart,
  crossed,
  reverse,
  split,
  result,
}: RangeRead) {
  // A range clear separates two storage reads. The leading read can exhaust
  // its side of the keyspace before the opposite selector is resolved.
  const pastStart =
    (before < 0 && before < after) ||
    ((crossed || split) && !reverse && endAtStart);
  const extraLookup = crossed && !reverse && !result.length ? 1 : 0;
  const pastEnd =
    (after > 0 && after > before + extraLookup) ||
    (reverse && (split || (crossed && before > 0)));
  return { pastStart, pastEnd };
}

/** Protect the original anchors and the part of the keyspace the scan observed. */
export function observedRange(read: RangeRead): KeyRange {
  const { left, right, start, stop, reverse, full, result } = read;
  const { pastStart, pastEnd } = pastEdges(read);
  // Only protect the observed side of a limited scan.
  const ordered = left.compare(right) < 0;
  let low = ordered ? left : right;
  let high = ordered ? right : left;
  if (ordered && full) {
    if (reverse && start.offset <= 1) {
      low = right;
    }
    if (!reverse && stop.offset > 0) {
      high = left;
    }
  }
  if (start.offset <= 0 && pastStart && !(reverse && full)) {
    low = START;
  }
  if (stop.offset > 0 && pastEnd && (reverse || !full)) {
    high = END;
  }
  if (!result.length) {
    return { begin: low, end: high };
  }
  return includeRows(
    { begin: low, end: high },
    result,
    reverse,
    start.offset <= 0,
    stop.offset > 0,
  );
}

function includeRows(
  { begin: low, end: high }: KeyRange,
  result: KeyValue[],
  reverse: boolean,
  backwardStart: boolean,
  forwardStop: boolean,
): KeyRange {
  const smallest = result[reverse ? result.length - 1 : 0]!.key;
  const largest = result[reverse ? 0 : result.length - 1]!.key;
  if ((reverse || backwardStart) && smallest.compare(low) < 0) {
    low = Buffer.from(smallest);
  }
  if ((!reverse || forwardStop) && largest.compare(high) >= 0) {
    high = keyAfter(largest);
  }
  return { begin: low, end: high };
}
