#!/usr/bin/env node
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { bytes, integer, prefixRange } from "./bytes.js";
import { openCluster } from "./cluster.js";
import { open, type Transaction } from "./database.js";
import { FDBError } from "./errors.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName =
  invokedName === "foundationdb-typescript" ? invokedName : "foundationdb-ts";

const help = `Usage: ${cliName} (--db FILE | --cluster FILE) [options] COMMAND

  get KEY                       Print a JSON string or null
  set KEY VALUE                 Write a value
  clear KEY                     Delete one key
  clear-range BEGIN END         Delete a half-open range
  add KEY INTEGER               Add a signed 64-bit integer
  scan [PREFIX]                 Print matching rows as JSON Lines
  range BEGIN END               Print rows in a half-open range
  size [PREFIX]                 Print estimated key and value bytes
  split BEGIN END BYTES         Print adjacent scan ranges as JSON Lines
  batch                         Commit a JSON array of writes from stdin

Options:
  --hex                         Read and print keys and values in hex
  --limit N                     Limit scan or range rows
  --reverse                     Scan in descending key order
  -h, --help                    Show this help
  --version                     Print the installed version

Example:
  echo '[["set","city","Oslo"],["add","visits","1"]]' | ${cliName} --db shop.sqlite batch`;

function mainArgs() {
  return parseArgs({
    allowPositionals: true,
    options: {
      db: { type: "string" },
      cluster: { type: "string" },
      hex: { type: "boolean" },
      limit: { type: "string" },
      reverse: { type: "boolean" },
      help: { type: "boolean", short: "h" },
    },
  });
}
function decimal(
  name: string,
  input: string,
  min = 0,
  max = 0x7fffffff,
): number {
  if (!/^\d+$/.test(input)) {
    throw new RangeError(`Expected decimal digits for ${name}`);
  }
  return integer(name, Number(input), min, max);
}

function scanOptions(
  command: string,
  flags: ReturnType<typeof mainArgs>["values"],
) {
  if (
    command !== "scan" &&
    command !== "range" &&
    (flags.limit !== undefined || flags.reverse)
  ) {
    throw new Error("--limit and --reverse apply to scan and range");
  }
  return {
    limit: decimal("limit", flags.limit ?? "0"),
    reverse: !!flags.reverse,
  };
}

function openTarget(flags: ReturnType<typeof mainArgs>["values"]) {
  if (
    (flags.db === undefined) === (flags.cluster === undefined) ||
    flags.cluster === ""
  ) {
    throw new Error("Choose one of --db FILE or --cluster FILE");
  }
  return flags.cluster !== undefined
    ? openCluster({ clusterFile: flags.cluster })
    : open({ path: flags.db! });
}

async function main(): Promise<void> {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as {
      version: string;
    };
    console.log(version);
    return;
  }
  const { values: flags, positionals } = mainArgs();
  if (flags.help || !positionals.length) {
    console.log(help);
    return;
  }
  const [command, ...args] = positionals;
  const options = scanOptions(command!, flags);
  function decode(value: string): Buffer {
    if (!flags.hex) {
      return bytes(value);
    }
    if (!/^(?:[0-9a-f]{2})*$/i.test(value)) {
      throw new TypeError("Expected hexadecimal byte pairs");
    }
    return Buffer.from(value, "hex");
  }
  const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  function encode(value: Buffer): string {
    if (flags.hex) {
      return value.toString("hex");
    }
    try {
      return utf8.decode(value);
    } catch {
      throw new Error("Use --hex to print binary data");
    }
  }

  function write(tx: Transaction, row: unknown): void {
    if (
      !Array.isArray(row) ||
      !row.every((field) => typeof field === "string")
    ) {
      throw new TypeError("Each operation must be an array of strings");
    }
    const [op, key = "", value = ""] = row;
    if (op === "set" && row.length === 3) {
      tx.set(decode(key), decode(value));
    } else if (op === "clear" && row.length === 2) {
      tx.clear(decode(key));
    } else if (op === "clear-range" && row.length === 3) {
      tx.clearRange(decode(key), decode(value));
    } else if (op === "add" && row.length === 3 && /^-?\d+$/.test(value)) {
      tx.add(decode(key), BigInt(value));
    } else {
      throw new Error("Invalid write command or arguments. See --help");
    }
  }
  const db = openTarget(flags);
  try {
    if (command === "get" && args.length === 1) {
      const value = await db.get(decode(args[0]!));
      console.log(JSON.stringify(value ? encode(value) : null));
    } else if (command === "size" && args.length <= 1) {
      const { begin, end } = prefixRange(decode(args[0] ?? ""));
      console.log(await db.getEstimatedRangeSizeBytes(begin, end));
    } else if (command === "split" && args.length === 3) {
      const points = await db.getRangeSplitPoints(
        decode(args[0]!),
        decode(args[1]!),
        decimal("chunk size", args[2]!, 1, Number.MAX_SAFE_INTEGER),
      );
      for (let i = 1; i < points.length; i++) {
        console.log(
          JSON.stringify({
            begin: encode(points[i - 1]!),
            end: encode(points[i]!),
          }),
        );
      }
    } else if (
      (command === "scan" && args.length <= 1) ||
      (command === "range" && args.length === 2)
    ) {
      const [begin, end] =
        command === "scan"
          ? prefix(decode(args[0] ?? ""))
          : [decode(args[0]!), decode(args[1]!)];
      for await (const row of db.scan(begin, end, options)) {
        console.log(
          JSON.stringify({ key: encode(row.key), value: encode(row.value) }),
        );
      }
    } else if (command === "batch" && !args.length) {
      const rows: unknown = JSON.parse(readFileSync(0, "utf8"));
      if (!Array.isArray(rows)) {
        throw new TypeError("Expected an array of write operations");
      }
      await db.transact((tx) => {
        for (const row of rows) {
          write(tx, row);
        }
      });
    } else {
      await db.transact((tx) => write(tx, positionals));
    }
  } finally {
    db.close();
  }
}
function prefix(value: Buffer): [Buffer, Buffer] {
  const { begin, end } = prefixRange(value);
  return [begin, end];
}

main().catch((error) => {
  const message = error instanceof Error ? error.message : String(error);
  console.error(
    error instanceof FDBError ? `FDB ${error.code}: ${message}` : message,
  );
  if (
    error instanceof Error &&
    "code" in error &&
    error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION"
  ) {
    console.error(`Run ${cliName} --help for usage.`);
  }
  process.exitCode = 1;
});
