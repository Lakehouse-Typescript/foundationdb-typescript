import { END, MAX_VALUE_SIZE, keyAfter, type KeyRange } from "./bytes.js";

// Values are the mutation codes accepted by the C API.
export const mutations = {
  add: 2,
  bitAnd: 6,
  bitOr: 7,
  bitXor: 8,
  appendIfFits: 9,
  max: 12,
  min: 13,
  setVersionstampedKey: 14,
  setVersionstampedValue: 15,
  byteMin: 16,
  byteMax: 17,
  compareAndClear: 20,
} as const;
export type AtomicOperation = keyof typeof mutations;
export type Mutation =
  | { type: "clearRange"; key: Buffer; end: Buffer }
  | { type: "clear"; key: Buffer }
  | { type: "set" | AtomicOperation; key: Buffer; value: Buffer };

export function mutationSize(m: Mutation): number {
  let operand: number;
  if (m.type === "clearRange") {
    operand = m.end.length;
  } else if (m.type === "clear") {
    operand = m.key.length + 1;
  } else {
    operand = m.value.length;
  }
  return 44 + m.key.length + operand;
}

export function stampOffset(data: Buffer): number {
  if (data.length < 14) {
    throw new RangeError("Expected ten version bytes and a four-byte offset");
  }
  const pos = data.readUInt32LE(data.length - 4);
  if (pos > data.length - 14) {
    throw new RangeError("Versionstamp offset is outside its operand");
  }
  return pos;
}

export function substitute(data: Buffer, stamp: Buffer): Buffer {
  const pos = stampOffset(data);
  const result = Buffer.from(data.subarray(0, -4));
  stamp.copy(result, pos);
  return result;
}

export function stampRange(key: Buffer, readVersion?: bigint): KeyRange {
  const lower = Buffer.alloc(10);
  if (readVersion !== undefined) {
    lower.writeBigUInt64BE(readVersion + 1n);
  }
  const begin = substitute(key, lower);
  const end = keyAfter(substitute(key, Buffer.alloc(10, 255)));
  return { begin, end: end.compare(END) >= 0 ? END : end };
}

export function applyAtomic(
  op: AtomicOperation,
  current: Buffer | undefined,
  value: Buffer,
): Buffer | undefined {
  if (op === "compareAndClear") {
    return current?.equals(value) ? undefined : current;
  }
  if (!current) {
    return value;
  }
  if (op === "byteMin") {
    return current.compare(value) < 0 ? current : value;
  }
  if (op === "byteMax") {
    return current.compare(value) > 0 ? current : value;
  }
  if (op === "appendIfFits") {
    return current.length + value.length > MAX_VALUE_SIZE
      ? current
      : Buffer.concat([current, value]);
  }
  const result = Buffer.alloc(value.length);
  current.copy(result);
  if (op === "min" || op === "max") {
    for (let i = value.length - 1; i >= 0; i--) {
      if (result[i] !== value[i]) {
        return result[i]! > value[i]! === (op === "max") ? result : value;
      }
    }
    return value;
  }
  let carry = 0;
  for (let i = 0; i < value.length; i++) {
    const a = result[i]!,
      b = value[i]!;
    switch (op) {
      case "add": {
        const sum = a + b + carry;
        result[i] = sum;
        carry = sum >>> 8;
        break;
      }
      case "bitAnd":
        result[i] = a & b;
        break;
      case "bitOr":
        result[i] = a | b;
        break;
      case "bitXor":
        result[i] = a ^ b;
        break;
      default:
        throw new TypeError("Expected an atomic value operation");
    }
  }
  return result;
}
