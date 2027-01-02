import { randomInt } from "node:crypto";
import { keyAfter, readInt64, strinc } from "./bytes.js";
import type { Transaction } from "./database.js";
import { pack, Subspace } from "./tuple.js";

const VERSION = Buffer.from("version");
const HCA = Buffer.from("hca");
const FORMAT = Buffer.alloc(12);
FORMAT.writeUInt32LE(1);

export class DirectoryError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "DirectoryError";
  }
}

export function startsWith(data: Buffer, prefix: Buffer): boolean {
  return prefix.equals(data.subarray(0, prefix.length));
}
function binary(value: unknown): Buffer {
  if (!Buffer.isBuffer(value)) {
    throw new DirectoryError("Invalid directory metadata");
  }
  return value;
}

function windowSize(start: number): number {
  if (start < 255) {
    return 64;
  }
  return start < 65535 ? 1024 : 8192;
}

export class Scope {
  readonly nodes: Subspace;
  readonly root: Subspace;
  constructor(
    nodePrefix: Buffer,
    readonly content: Buffer,
    readonly manual: boolean,
  ) {
    if (!nodePrefix.length) {
      throw new DirectoryError("Expected a nonempty metadata prefix");
    }
    this.nodes = new Subspace([], nodePrefix);
    this.root = this.nodes.subspace([nodePrefix]);
  }
  async check(tx: Transaction, write = false): Promise<void> {
    const key = this.root.pack([VERSION]);
    const version = await tx.get(key);
    if (!version) {
      if (write) {
        tx.set(key, FORMAT);
      }
    } else if (
      version.length !== 12 ||
      version.readUInt32LE() > 1 ||
      (write && version.readUInt32LE(4) > 0)
    ) {
      throw new DirectoryError("Incompatible directory layer version");
    }
  }
  async available(reader: Transaction, prefix: Buffer): Promise<boolean> {
    const metadata = this.nodes.prefix;
    if (
      !prefix.length ||
      startsWith(prefix, metadata) ||
      startsWith(metadata, prefix)
    ) {
      return false;
    }
    const node = this.nodes.pack([prefix]);
    const [previous] = await reader.getRange(
      this.nodes.range().begin,
      keyAfter(node),
      { reverse: true, limit: 1 },
    );
    if (
      previous &&
      startsWith(prefix, binary(this.nodes.unpack(previous.key)[0]))
    ) {
      return false;
    }
    const next = await reader.getRange(
      node,
      this.nodes.pack([strinc(prefix)]),
      { limit: 1 },
    );
    return !next.length;
  }

  async allocate(tx: Transaction): Promise<Buffer> {
    const counters = this.root.subspace([HCA, 0]);
    const recent = this.root.subspace([HCA, 1]);
    const { begin, end } = counters.range();
    const [last] = await tx.snapshot.getRange(begin, end, {
      limit: 1,
      reverse: true,
    });
    let start = last ? counters.unpack(last.key)[0] : 0;
    if (
      typeof start !== "number" ||
      !Number.isSafeInteger(start) ||
      start < 0
    ) {
      throw new DirectoryError("Invalid allocation window");
    }
    for (;;) {
      const size = windowSize(start);
      const counter = counters.pack([start]);
      tx.add(counter, 1);
      const count = readInt64((await tx.snapshot.get(counter))!);
      if (count * 2n < BigInt(size)) {
        const first = randomInt(size);
        for (let i = 0; i < size; i++) {
          const candidate = start + ((first + i) % size);
          const key = recent.pack([candidate]);
          if (await tx.get(key)) {
            continue;
          }
          tx.set(key, "");
          const prefix = pack([candidate], this.content);
          if (
            (await tx.getPrefix(prefix, { limit: 1 })).length ||
            // Include the prefix check in conflict detection. A concurrent
            // manual allocation can claim an ancestor or descendant.
            !(await this.available(tx, prefix))
          ) {
            throw new DirectoryError(
              "Allocated prefix overlaps existing data or metadata",
            );
          }
          return prefix;
        }
      }
      start += size;
      tx.clearRange(counters.prefix, counters.pack([start]));
      tx.nextWriteNoWriteConflictRange();
      tx.clearRange(recent.prefix, recent.pack([start]));
    }
  }
}
