import { bytes, integer, type Bytes, type KeyRange } from "./bytes.js";

export type TupleItem =
  | null
  | Uint8Array
  | string
  | number
  | bigint
  | boolean
  | Float32
  | Float64
  | UUID
  | Versionstamp
  | Tuple;
export type Tuple = readonly TupleItem[];
const MAX_DEPTH = 128;
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export class UUID {
  readonly #data: Buffer;
  constructor(value: string | Uint8Array) {
    if (typeof value === "string") {
      if (!/^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(value)) {
        throw new TypeError("Invalid UUID");
      }
      this.#data = Buffer.from(value.replaceAll("-", ""), "hex");
    } else {
      if (value.length !== 16) {
        throw new RangeError("Expected 16 UUID bytes");
      }
      this.#data = bytes(value);
    }
  }
  toBytes(): Buffer {
    return Buffer.from(this.#data);
  }
  toString(): string {
    const s = this.#data.toString("hex");
    return [
      s.slice(0, 8),
      s.slice(8, 12),
      s.slice(12, 16),
      s.slice(16, 20),
      s.slice(20),
    ].join("-");
  }
}

export class Versionstamp {
  readonly #version: Buffer;
  private constructor(
    version: Uint8Array,
    public readonly userVersion: number,
  ) {
    if (version.length !== 10) {
      throw new RangeError("Expected a 10-byte transaction version");
    }
    integer("userVersion", userVersion, 0, 65535);
    this.#version = bytes(version);
  }
  static incomplete(userVersion = 0): Versionstamp {
    return new Versionstamp(Buffer.alloc(10, 0xff), userVersion);
  }
  static complete(version: Uint8Array, userVersion = 0): Versionstamp {
    const stamp = new Versionstamp(version, userVersion);
    if (!stamp.isComplete) {
      throw new RangeError(
        "The all-ff transaction version denotes an incomplete stamp",
      );
    }
    return stamp;
  }
  static fromBytes(value: Uint8Array): Versionstamp {
    if (value.length !== 12) {
      throw new RangeError("Expected 12 versionstamp bytes");
    }
    return new Versionstamp(
      value.subarray(0, 10),
      bytes(value).readUInt16BE(10),
    );
  }
  get isComplete(): boolean {
    return this.#version.some((b) => b !== 0xff);
  }
  get transactionVersion(): Buffer | undefined {
    return this.isComplete ? Buffer.from(this.#version) : undefined;
  }
  toBytes(): Buffer {
    const data = Buffer.alloc(12);
    this.#version.copy(data);
    data.writeUInt16BE(this.userVersion, 10);
    return data;
  }
}

abstract class FloatingPoint {
  readonly #data: Buffer;
  protected constructor(input: number | Uint8Array, size: 4 | 8) {
    if (typeof input === "number") {
      this.#data = Buffer.alloc(size);
      if (size === 4) {
        this.#data.writeFloatBE(input);
      } else {
        this.#data.writeDoubleBE(input);
      }
    } else {
      if (input.length !== size) {
        throw new RangeError(`Expected ${size} IEEE bytes`);
      }
      this.#data = bytes(input);
    }
  }
  get value(): number {
    return this.#data.length === 4
      ? this.#data.readFloatBE()
      : this.#data.readDoubleBE();
  }
  toBytes(): Buffer {
    return Buffer.from(this.#data);
  }
}
export class Float32 extends FloatingPoint {
  constructor(value: number | Uint8Array) {
    super(value, 4);
  }
}
export class Float64 extends FloatingPoint {
  constructor(value: number | Uint8Array) {
    super(value, 8);
  }
}

function adjustFloat(data: Buffer, encoding: boolean): Buffer {
  if (data[0]! >= 0x80 === encoding) {
    for (let i = 0; i < data.length; i++) {
      data[i] = data[i]! ^ 0xff;
    }
  } else {
    data[0] = data[0]! ^ 0x80;
  }
  return data;
}

function encodeInteger(value: bigint): Buffer {
  if (value === 0n) {
    return Buffer.of(0x14);
  }
  const negative = value < 0n;
  const hex = (negative ? -value : value).toString(16);
  const length = Math.ceil(hex.length / 2);
  if (length > 255) {
    throw new RangeError("Tuple integer exceeds 255 bytes");
  }
  const payload = Buffer.from(hex.padStart(length * 2, "0"), "hex");
  if (negative) {
    for (let i = 0; i < length; i++) {
      payload[i] = payload[i]! ^ 255;
    }
  }
  let code: Buffer;
  if (length <= 8) {
    code = Buffer.of(0x14 + (negative ? -length : length));
  } else if (negative) {
    code = Buffer.of(0x0b, 255 - length);
  } else {
    code = Buffer.of(0x1d, length);
  }
  return Buffer.concat([code, payload]);
}

function encodeString(item: Bytes): Buffer {
  if (typeof item === "string" && /[\ud800-\udfff]/u.test(item)) {
    throw new TypeError("Unpaired surrogate in tuple string");
  }
  const data = bytes(item);
  const n = data.length;
  let zeros = 0;
  for (const b of data) {
    if (!b) {
      zeros++;
    }
  }
  const out = Buffer.alloc(n + zeros + 2);
  out[0] = typeof item === "string" ? 2 : 1;
  let pos = 1;
  for (const b of data) {
    out[pos++] = b;
    if (!b) {
      out[pos++] = 255;
    }
  }
  return out;
}

function isInteger(item: number | bigint): boolean {
  return (
    typeof item === "bigint" ||
    (typeof item === "number" && Number.isInteger(item) && !Object.is(item, -0))
  );
}

function encode(tuple: Tuple, prefix: Bytes, stamped: boolean): Buffer {
  const parts = [bytes(prefix)];
  let size = parts[0]!.length;
  let offset: number | undefined;
  function push(data: Buffer) {
    parts.push(data);
    size += data.length;
  }
  function visit(items: Tuple, depth: number) {
    if (!Array.isArray(items)) {
      throw new TypeError("Expected a tuple array");
    }
    if (depth > MAX_DEPTH) {
      throw new RangeError("Tuple nesting exceeds 128 levels");
    }
    for (const item of items) {
      if (item === null) {
        push(depth ? Buffer.of(0, 255) : Buffer.of(0));
      } else if (typeof item === "string" || item instanceof Uint8Array) {
        push(encodeString(item));
      } else if (
        (typeof item === "bigint" || typeof item === "number") &&
        isInteger(item)
      ) {
        if (typeof item === "number" && !Number.isSafeInteger(item)) {
          throw new RangeError("Use bigint or Float64 for large numbers");
        }
        push(encodeInteger(BigInt(item)));
      } else if (typeof item === "number" || item instanceof FloatingPoint) {
        const float = typeof item === "number" ? new Float64(item) : item;
        push(Buffer.of(float instanceof Float32 ? 0x20 : 0x21));
        push(adjustFloat(float.toBytes(), true));
      } else if (typeof item === "boolean") {
        push(Buffer.of(item ? 0x27 : 0x26));
      } else if (item instanceof UUID) {
        push(Buffer.of(0x30));
        push(item.toBytes());
      } else if (item instanceof Versionstamp) {
        push(Buffer.of(0x33));
        if (!item.isComplete) {
          if (!stamped || offset !== undefined) {
            throw new TypeError(
              "Use packWithVersionstamp with exactly one incomplete versionstamp",
            );
          }
          offset = size;
        }
        push(item.toBytes());
      } else if (Array.isArray(item)) {
        push(Buffer.of(5));
        visit(item, depth + 1);
        push(Buffer.of(0));
      } else {
        throw new TypeError("Unsupported tuple element");
      }
    }
  }
  visit(tuple, 0);
  if (stamped) {
    if (offset === undefined) {
      throw new TypeError("Expected an incomplete versionstamp");
    }
    const tail = Buffer.alloc(4);
    tail.writeUInt32LE(offset);
    push(tail);
  }
  return Buffer.concat(parts, size);
}

export function pack(tuple: Tuple, prefix: Bytes = ""): Buffer {
  return encode(tuple, prefix, false);
}
export function packWithVersionstamp(tuple: Tuple, prefix: Bytes = ""): Buffer {
  return encode(tuple, prefix, true);
}

export interface UnpackOptions {
  /** "auto" returns a number for safe integers. "bigint" keeps every integer exact and uniform. */
  readonly integers?: "auto" | "bigint";
}

function decodeInteger(
  data: Buffer,
  index: number,
  length: number,
  negative: boolean,
  mode: "auto" | "bigint",
): number | bigint {
  // Fixed-width reads cover the common signed 64-bit key path.
  if (length <= 6) {
    const raw = length ? data.readUIntBE(index, length) : 0;
    const value = negative ? raw - (2 ** (8 * length) - 1) : raw;
    return mode === "bigint" ? BigInt(value) : value;
  }
  let value: bigint;
  if (length === 8) {
    const raw = data.readBigUInt64BE(index);
    value = negative ? raw - 0xffff_ffff_ffff_ffffn : raw;
  } else if (length === 7) {
    const raw =
      (BigInt(data.readUIntBE(index, 6)) << 8n) | BigInt(data[index + 6]!);
    value = negative ? raw - 0xff_ffff_ffff_ffffn : raw;
  } else {
    const mask = negative ? 255 : 0;
    value = 0n;
    for (let i = 0; i < length; i++) {
      value = (value << 8n) | BigInt(data[index + i]! ^ mask);
    }
    if (negative) {
      value = -value;
    }
  }
  if (mode === "bigint") {
    return value;
  }
  const num = Number(value);
  return Number.isSafeInteger(num) ? num : value;
}

export function unpack(input: Uint8Array): TupleItem[];
export function unpack(input: Uint8Array, options?: UnpackOptions): TupleItem[];
export function unpack(
  input: Uint8Array,
  options: UnpackOptions = {},
): TupleItem[] {
  const mode = options.integers ?? "auto";
  if (mode !== "auto" && mode !== "bigint") {
    throw new TypeError('Expected integers to be "auto" or "bigint"');
  }
  // Visit the input synchronously. Each returned byte string owns its bytes.
  const data = Buffer.isBuffer(input) ? input : bytes(input);
  let index = 0;
  function take(n: number): Buffer {
    if (index + n > data.length) {
      throw new RangeError(`Truncated tuple at byte ${index}`);
    }
    const buf = data.subarray(index, index + n);
    index += n;
    return buf;
  }
  function readString(): Buffer {
    let end = data.indexOf(0, index);
    if (end < 0) {
      throw new RangeError("Unterminated tuple string");
    }
    if (data[end + 1] !== 255) {
      const value = data.subarray(index, end);
      index = end + 1;
      return value;
    }
    const parts: Buffer[] = [];
    while (data[end + 1] === 255) {
      parts.push(data.subarray(index, end + 1));
      index = end + 2;
      end = data.indexOf(0, index);
      if (end < 0) {
        throw new RangeError("Unterminated tuple string");
      }
    }
    parts.push(data.subarray(index, end));
    index = end + 1;
    return Buffer.concat(parts);
  }
  function read(depth: number): TupleItem[] {
    if (depth > MAX_DEPTH) {
      throw new RangeError("Tuple nesting exceeds 128 levels");
    }
    const result: TupleItem[] = [];
    while (index < data.length) {
      const type = data[index++]!;
      if (!type) {
        if (depth) {
          if (data[index] !== 255) {
            return result;
          }
          index++;
        }
        result.push(null);
      } else if (type === 1 || type === 2) {
        const value = readString();
        result.push(type === 1 ? Buffer.from(value) : decoder.decode(value));
      } else if (type === 5) {
        result.push(read(depth + 1));
      } else if (type >= 0x0b && type <= 0x1d) {
        const negative = type < 0x14;
        const mask = negative ? 255 : 0;
        let length = Math.abs(type - 0x14);
        if (length === 9) {
          length = take(1)[0]! ^ mask;
          if (length < 8) {
            throw new RangeError("Invalid extended integer length");
          }
        }
        if (index + length > data.length) {
          throw new RangeError(`Truncated tuple at byte ${index}`);
        }
        result.push(decodeInteger(data, index, length, negative, mode));
        index += length;
      } else if (type === 0x20) {
        result.push(new Float32(adjustFloat(Buffer.from(take(4)), false)));
      } else if (type === 0x21) {
        const value = new Float64(adjustFloat(Buffer.from(take(8)), false));
        result.push(
          Number.isInteger(value.value) || Number.isNaN(value.value)
            ? value
            : value.value,
        );
      } else if (type === 0x26 || type === 0x27) {
        result.push(type === 0x27);
      } else if (type === 0x30) {
        result.push(new UUID(take(16)));
      } else if (type === 0x33) {
        result.push(Versionstamp.fromBytes(take(12)));
      } else {
        throw new RangeError(
          `Unknown tuple code 0x${type.toString(16)} at byte ${index - 1}`,
        );
      }
    }
    if (depth) {
      throw new RangeError("Unterminated nested tuple");
    }
    return result;
  }
  return read(0);
}

/** All proper tuple descendants of the supplied tuple. */
export function range(tuple: Tuple = [], prefix: Bytes = ""): KeyRange {
  const key = pack(tuple, prefix);
  return {
    begin: Buffer.concat([key, Buffer.of(0)]),
    end: Buffer.concat([key, Buffer.of(255)]),
  };
}
export function compare(left: Tuple, right: Tuple): number {
  return Buffer.compare(pack(left), pack(right));
}

export class Subspace {
  readonly #prefix: Buffer;
  constructor(tuple: Tuple = [], rawPrefix: Bytes = "") {
    this.#prefix = pack(tuple, rawPrefix);
  }
  get prefix(): Buffer {
    return Buffer.from(this.#prefix);
  }
  subspace(tuple: Tuple): Subspace {
    return new Subspace(tuple, this.prefix);
  }
  pack(tuple: Tuple = []): Buffer {
    return pack(tuple, this.prefix);
  }
  packWithVersionstamp(tuple: Tuple): Buffer {
    return packWithVersionstamp(tuple, this.prefix);
  }
  contains(key: Uint8Array): boolean {
    const prefix = this.prefix;
    return prefix.equals(key.subarray(0, prefix.length));
  }
  unpack(key: Uint8Array): TupleItem[];
  unpack(key: Uint8Array, options?: UnpackOptions): TupleItem[];
  unpack(key: Uint8Array, options?: UnpackOptions): TupleItem[] {
    const prefix = this.prefix;
    if (!prefix.equals(key.subarray(0, prefix.length))) {
      throw new RangeError("Key lies outside this subspace");
    }
    return unpack(key.subarray(prefix.length), options);
  }
  range(tuple: Tuple = []): KeyRange {
    return range(tuple, this.prefix);
  }
}
