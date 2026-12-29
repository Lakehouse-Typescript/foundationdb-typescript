import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer } from "node:net";
import { promisify } from "node:util";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { fileURLToPath } from "node:url";
import {
  open,
  openCluster,
  directory,
  pack,
  Float32,
  Float64,
  UUID,
  Versionstamp,
  packWithVersionstamp,
  KeySelector,
} from "foundationdb-typescript";
import { contract } from "../test/contract.mjs";

const run = promisify(execFile);
const python = process.env.PYTHON ?? "python3";

async function port() {
  const listener = createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const { port } = listener.address();
  await new Promise((resolve) => listener.close(resolve));
  return port;
}

async function crossLanguage(db, clusterFile) {
  const users = await directory.create(db, ["shop", "users"], {
    layer: "people",
  });
  const org = await directory.create(db, "org", { layer: "partition" });
  const accounts = await org.createOrOpen(db, "accounts");
  await db.transact((tx) => {
    tx.set(users.pack(["Ada", 42]), "Oslo");
    tx.set(accounts.pack([42]), "active");
  });
  const { stdout } = await run(
    python,
    [fileURLToPath(new URL("./reference.py", import.meta.url)), clusterFile],
    { timeout: 20000 },
  );
  const vectors = JSON.parse(stdout);
  assert.deepEqual(
    (await directory.open(db, ["shop", "buyers"])).prefix,
    users.prefix,
  );
  assert.deepEqual(
    await db.get((await org.open(db, "logs")).pack([1])),
    Buffer.from("done"),
  );
  const actual = [];
  for (let i = -128; i <= 128; i++) {
    actual.push(
      pack([
        i,
        -(2n ** BigInt(Math.abs(i))),
        [null, Buffer.of(i, 0, 255)],
        "a\0世界",
        i % 2 === 0,
      ]).toString("hex"),
    );
  }
  actual.push(
    pack([
      new Float32(-42),
      new Float64(1),
      -0,
      new UUID("abcdefff-0000-4123-9876-000000000001"),
      Versionstamp.complete(Buffer.alloc(10, 3), 42),
    ]).toString("hex"),
  );
  actual.push(
    packWithVersionstamp(
      ["α", [null, Versionstamp.incomplete(65000)]],
      Buffer.of(0, 98),
    ).toString("hex"),
  );
  assert.deepEqual(actual, vectors);
  console.log(
    `Python interoperability passed for directories, partitions and ${vectors.length} tuple encodings.`,
  );
}

async function differential(db) {
  const local = open();
  let seed = 47093;
  const next = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed * n) / 0x100000000);
  };
  const data = () =>
    Buffer.from(Array.from({ length: next(10) }, () => next(256)));
  const key = () => Buffer.of(100, next(64));
  const ops = [
    "bitAnd",
    "bitOr",
    "bitXor",
    "add",
    "byteMin",
    "byteMax",
    "min",
    "max",
    "appendIfFits",
    "compareAndClear",
    "set",
    "clear",
  ];
  try {
    for (let batch = 0; batch < 60; batch++) {
      const commands = Array.from({ length: 50 }, () => [
        ops[next(ops.length)],
        key(),
        data(),
      ]);
      const body = (tx) => {
        for (const [op, k, v] of commands) {
          if (op === "clear") tx.clear(k);
          else if (op === "set") tx.set(k, v);
          else tx.atomic(op, k, v);
        }
      };
      await db.transact(body);
      await local.transact(body);
      assert.deepEqual(
        await local.getRange(),
        await db.getRange(),
        `mutation batch ${batch}`,
      );
      const begin = new KeySelector(key(), !!next(2), next(9) - 4);
      const end = new KeySelector(key(), !!next(2), next(9) - 4);
      const options = { limit: next(12), reverse: !!next(2) };
      assert.deepEqual(
        await local.getRange(begin, end, options),
        await db.getRange(begin, end, options),
        `selectors in batch ${batch}`,
      );
    }
    console.log(
      "3,000 seeded mutations and 60 selector ranges matched the cluster.",
    );
  } finally {
    local.close();
  }
}

async function selectorConflicts(db) {
  const local = open();
  let seed = 121;
  const random = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return Math.floor((seed * n) / 2 ** 32);
  };
  const bound = () =>
    new KeySelector(
      String.fromCharCode(97 + random(9)),
      !!random(2),
      random(8) - 3,
    );
  try {
    for (const backend of [db, local])
      await backend.transact((tx) => {
        for (const k of "bdfh") tx.set(k, k);
      });
    for (let i = 0; i < 1200; i++) {
      const start = bound(),
        stop = bound();
      const options = { reverse: !!random(2), limit: random(4) };
      const query = async (backend) => {
        const tx = backend.createTransaction();
        try {
          const rows = await tx.getRange(start, stop, options);
          return { rows, conflicts: await tx.getReadConflictRanges() };
        } finally {
          tx.cancel();
        }
      };
      assert.deepEqual(
        await query(local),
        await query(db),
        JSON.stringify({ i, start, stop, options }),
      );
    }
    console.log(
      "1,200 selector results and read conflict ranges matched the cluster.",
    );
  } finally {
    local.close();
  }
}

async function testCluster() {
  const address = `127.0.0.1:${await port()}`;
  const tmp = mkdtempSync(join(tmpdir(), "foundationdb-ts-cluster-"));
  const clusterFile = join(tmp, "fdb.cluster");
  let server, db;
  try {
    const data = join(tmp, "data"),
      logs = join(tmp, "logs");
    mkdirSync(data);
    mkdirSync(logs);
    writeFileSync(
      clusterFile,
      `test:${randomBytes(12).toString("hex")}@${address}\n`,
    );
    server = spawn(
      process.env.FDBSERVER ?? "fdbserver",
      [
        "-p",
        address,
        "-l",
        address,
        "-C",
        clusterFile,
        "-d",
        data,
        "-L",
        logs,
        "--memory",
        "1GiB",
        "--cache-memory",
        "128MiB",
      ],
      { cwd: tmp, stdio: ["ignore", "ignore", "inherit"] },
    );
    await once(server, "spawn");
    const cli = process.env.FDBCLI ?? "fdbcli";
    const configured = await run(
      cli,
      [
        "--timeout",
        "15",
        "-C",
        clusterFile,
        "--exec",
        "configure new single memory",
      ],
      { timeout: 20000 },
    );
    assert.match(configured.stdout, /Database created/);
    db = openCluster({ clusterFile });
    for (const [name, body] of Object.entries(contract)) {
      await db.clearPrefix("");
      let timer;
      try {
        await Promise.race([
          body(db),
          new Promise((_, reject) => {
            timer = setTimeout(
              () => reject(new Error("Timeout: " + name)),
              15000,
            );
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
      console.log("Passed", name);
    }
    await db.clearPrefix("");
    await differential(db);
    await db.clearPrefix("");
    await selectorConflicts(db);
    await db.clearPrefix("");
    await crossLanguage(db, clusterFile);
  } finally {
    db?.close();
    if (server?.pid && server.exitCode === null && server.signalCode === null) {
      const stopped = once(server, "exit");
      server.kill();
      const timer = setTimeout(() => server.kill("SIGKILL"), 3000);
      await stopped;
      clearTimeout(timer);
    }
    rmSync(tmp, { recursive: true, force: true });
  }
}
await testCluster();
