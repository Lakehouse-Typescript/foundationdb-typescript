import { ErrorCode, FDBError } from "./errors.js";

export type Bytes = string | Uint8Array;
export interface KeyRange {
  readonly begin: Buffer;
  readonly end: Buffer;
}
export interface KeyValue {
  readonly key: Buffer;
  readonly value: Buffer;
}
export const MAX_KEY_SIZE = 10_000;
export const MAX_VALUE_SIZE = 100_000;
export const MAX_TRANSACTION_SIZE = 10_000_000;
export const START = Buffer.alloc(0);
export const END = Buffer.of(0xff);

export function bytes(input: Bytes): Buffer {
  if (typeof input === "string") {
    return Buffer.from(input);
  }
  if (!(input instanceof Uint8Array)) {
    throw new TypeError("Expected a string or Uint8Array");
  }
  return Buffer.from(input);
}

export function keyBytes(input: Bytes, boundary = false): Buffer {
  const key = bytes(input);
  if (key.length > MAX_KEY_SIZE) {
    throw new FDBError(ErrorCode.keyTooLarge, "Key exceeds 10,000 bytes");
  }
  if (key[0] === 0xff && !(boundary && key.length === 1)) {
    throw new FDBError(
      ErrorCode.keyOutsideLegalRange,
      "Key is in the reserved system keyspace",
    );
  }
  return key;
}

export function valueBytes(input: Bytes): Buffer {
  const value = bytes(input);
  if (value.length > MAX_VALUE_SIZE) {
    throw new FDBError(ErrorCode.valueTooLarge, "Value exceeds 100,000 bytes");
  }
  return value;
}

/** Smallest byte string strictly greater than this key. */
export function keyAfter(key: Bytes): Buffer {
  return Buffer.concat([bytes(key), Buffer.of(0)]);
}

/** Exclusive end of a nonempty byte prefix, carrying past trailing ff bytes. */
export function strinc(prefix: Bytes): Buffer {
  const data = bytes(prefix);
  let i = data.length - 1;
  while (i >= 0 && data[i] === 0xff) {
    i--;
  }
  if (i < 0) {
    throw new RangeError("Prefix has no finite successor");
  }
  data[i] = data[i]! + 1;
  return data.subarray(0, i + 1);
}

/** Includes the prefix key itself. The empty prefix covers all user keys. */
export function prefixRange(prefix: Bytes): KeyRange {
  const begin = keyBytes(prefix);
  return { begin, end: begin.length ? strinc(begin) : Buffer.from(END) };
}

export function int64(value: bigint | number): Buffer {
  if (typeof value === "number" && !Number.isSafeInteger(value)) {
    throw new RangeError("Use bigint for integers outside the safe range");
  }
  const result = Buffer.alloc(8);
  result.writeBigInt64LE(BigInt(value));
  return result;
}

export function readInt64(value: Uint8Array): bigint {
  if (value.length !== 8) {
    throw new RangeError("Expected an 8-byte integer");
  }
  return Buffer.from(value).readBigInt64LE();
}

export function integer(
  name: string,
  value: number,
  min = 0,
  max = 0x7fffffff,
): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new RangeError(
      `${name} must be an integer between ${min} and ${max}`,
    );
  }
  return value;
}

export class KeySelector {
  readonly key: Buffer;
  constructor(
    key: Bytes,
    public readonly orEqual: boolean,
    public readonly offset: number,
  ) {
    this.key = keyBytes(key, true);
    integer("offset", offset, -0x80000000);
  }
  static firstGreaterOrEqual(key: Bytes): KeySelector {
    return new KeySelector(key, false, 1);
  }
  static firstGreaterThan(key: Bytes): KeySelector {
    return new KeySelector(key, true, 1);
  }
  static lastLessOrEqual(key: Bytes): KeySelector {
    return new KeySelector(key, true, 0);
  }
  static lastLessThan(key: Bytes): KeySelector {
    return new KeySelector(key, false, 0);
  }
  add(delta: number): KeySelector {
    return new KeySelector(this.key, this.orEqual, this.offset + delta);
  }
}
export type KeyBound = Bytes | KeySelector;
export function selector(bound: KeyBound): KeySelector {
  return bound instanceof KeySelector
    ? new KeySelector(bound.key, bound.orEqual, bound.offset)
    : KeySelector.firstGreaterOrEqual(bound);
}
