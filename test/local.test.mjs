import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import {
  open,
  ErrorCode,
  FDBError,
  KeySelector,
  int64,
  readInt64,
  packWithVersionstamp,
  Versionstamp,
} from "foundationdb-typescript";

function database(t, options) {
  const db = open(options);
  t.after(() => db.close());
  return db;
}

test("a stale atomic read detects a write while blind atomics compose", async (t) => {
  const db = database(t);
  await db.add("a", 1);
  const current = db.createTransaction();
  current.add("a", 2);
  assert.equal(readInt64(await current.get("a")), 3n);
  await db.add("a", 5);
  await assert.rejects(current.commit(), { code: 1020 });
  const blind = db.createTransaction();
  await blind.getReadVersion();
  blind.add("a", 2);
  await db.add("a", 4);
  await blind.commit();
  assert.equal(readInt64(await db.get("a")), 12n);
});

test("reads separated by prior writes exclude only independent intervals", async (t) => {
  const db = database(t);
  for (const [key, conflict] of [
    ["a", true],
    ["b", false],
    ["b\0", true],
    ["d", false],
    ["e", true],
    ["f", true],
    ["g", false],
  ]) {
    const tx = db.createTransaction();
    tx.set("b", "2");
    tx.clearRange("c", "e");
    tx.add("f", 1);
    await tx.getRange("a", "g");
    await db.set(key, "new");
    tx.set("result", "value");
    if (conflict) {
      await assert.rejects(tx.commit(), { code: 1020 }, key);
    } else {
      await tx.commit();
    }
  }
  const tx = db.createTransaction();
  await tx.get("x");
  tx.set("x", "first");
  await db.set("x", "second");
  await assert.rejects(tx.commit(), { code: 1020 });
});

test("paged range merges track inserts, clears and atomics between pages in either direction", async (t) => {
  const db = database(t);
  await db.transact((tx) => {
    for (const key of ["a", "c", "e", "h"]) {
      tx.set(key, int64(1));
    }
  });
  for (const reverse of [false, true]) {
    const tx = db.createTransaction();
    tx.set("f", int64(5));
    tx.set("b", int64(2));
    tx.set("d", int64(4));
    tx.set("z", int64(7));
    const scan = tx.scan("b", "h", { reverse, batchSize: 1 });
    const first = (await scan.next()).value;
    assert.equal(first.key.toString(), reverse ? "f" : "b");
    first.key.fill(0);
    tx.set("d", int64(9));
    tx.add("d", 1);
    tx.clearRange("c", "d");
    tx.clear("e");
    tx.set("c\0", int64(3));
    const rows = [];
    for await (const { key, value } of scan) {
      rows.push([key.toString(), readInt64(value)]);
    }
    assert.deepEqual(
      rows,
      reverse
        ? [
            ["d", 10n],
            ["c\0", 3n],
            ["b", 2n],
          ]
        : [
            ["c\0", 3n],
            ["d", 10n],
            ["f", 5n],
          ],
    );
    tx.clearRange("b", "g");
    assert.deepEqual(await tx.getRange("b", "g", { reverse }), []);
    tx.add("c", -1);
    assert.deepEqual(await tx.snapshot.getRange("b", "g", { reverse }), [
      { key: Buffer.from("c"), value: int64(-1) },
    ]);
    tx.cancel();
  }
});

test("past and future reads are bounded, including deleted and restored keys", async (t) => {
  const db = database(t, { historyVersions: 2 });
  await db.set("k", "v1");
  const tx = db.createTransaction(),
    version = await tx.getReadVersion();
  await db.clear("k");
  await db.set("k", "v2");
  assert.equal(String(await tx.get("k")), "v1");
  const gap = db.createTransaction();
  gap.setReadVersion(version + 1n);
  assert.equal(await gap.get("k"), undefined);
  gap.cancel();
  await db.set("other", "x");
  await assert.rejects(tx.get("k"), { code: 1007 });
  tx.set("k", "expired");
  await assert.rejects(tx.commit(), { code: 1007 });
  const future = db.createTransaction();
  future.setReadVersion(version + 100n);
  await assert.rejects(future.get("x"), { code: 1009 });
  future.cancel();
  assert.equal(String(await db.get("k")), "v2");
});

test("range planning counts only live key and value bytes and keeps large rows intact", async (t) => {
  const db = database(t);
  await db.set("a", "previous");
  await db.set("x", "gone");
  await db.transact((tx) => {
    tx.set("a", "123");
    tx.set("b", "12");
    tx.set("c", "123456789");
    tx.set("d", "");
    tx.set("z", "outside");
    tx.clear("x");
  });
  const tx = db.createTransaction();
  await tx.getReadVersion();
  tx.clearPrefix("");
  assert.equal(await tx.getEstimatedRangeSizeBytes("a", "z"), 18);
  assert.deepEqual((await tx.getRangeSplitPoints("a", "z", 7)).map(String), [
    "a",
    "c",
    "d",
    "z",
  ]);
  await db.set("a", "1");
  assert.equal(await tx.snapshot.getEstimatedRangeSizeBytes("a", "z"), 16);
  assert.equal(await db.getEstimatedRangeSizeBytes(), 24);
  assert.deepEqual((await db.getRangeSplitPoints("e", "z", 1)).map(String), [
    "e",
    "z",
  ]);
  tx.cancel();
});

test("range clears skip stored spans and merge replacement keys and atomics in either direction", async (t) => {
  const db = database(t);
  const keys = Array.from("abcdefghijklmnop");
  await db.transact((tx) => {
    for (const k of keys) {
      tx.set(k, int64(9));
    }
  });
  const tx = db.createTransaction();
  await tx.getReadVersion();
  await db.set("j", int64(10));
  tx.clearRange("a", "c");
  tx.clearRange("e", "i");
  tx.clearRange("m", "q");
  tx.set("b", int64(3));
  tx.add("f", 2);
  tx.add("i", 1);
  tx.clear("k");
  tx.set("n", int64(5));
  const expected = new Map([
    ["b", 3n],
    ["c", 9n],
    ["d", 9n],
    ["f", 2n],
    ["i", 10n],
    ["j", 9n],
    ["l", 9n],
    ["n", 5n],
  ]);
  for (const reverse of [false, true]) {
    for (const begin of ["", "a", "b", "c", "e", "g", "k", "m", "p"]) {
      for (const end of ["b", "c", "h", "i", "k", "n", "z"]) {
        const rows = [...expected].filter(([k]) => begin <= k && k < end);
        if (reverse) {
          rows.reverse();
        }
        const actual = [];
        for await (const row of tx.snapshot.scan(begin, end, {
          reverse,
          batchSize: 2,
        })) {
          actual.push([String(row.key), readInt64(row.value)]);
        }
        assert.deepEqual(actual, rows, JSON.stringify({ begin, end, reverse }));
      }
    }
  }
  assert.equal(
    String(await tx.getKey(KeySelector.firstGreaterOrEqual("e"))),
    "f",
  );
  assert.equal(String(await tx.getKey(KeySelector.lastLessThan("n"))), "l");
  tx.cancel();
});

test("a later write replaces a versionstamped value at commit", async (t) => {
  const db = database(t);
  const value = packWithVersionstamp([Versionstamp.incomplete()]);
  const tx = db.createTransaction();
  tx.setVersionstampedValue("k", value);
  tx.set("k", "override");
  tx.setVersionstampedKey(
    packWithVersionstamp([Versionstamp.incomplete()], "log/"),
    "v",
  );
  await tx.commit();
  assert.equal(String(await db.get("k")), "override");
  assert.equal((await db.getPrefix("log/")).length, 1);
});

test("limited scans use one stable snapshot even when the consumer edits buffers", async (t) => {
  const db = database(t);
  for (const key of ["a", "b", "c", "d"]) {
    await db.set(key, key);
  }
  const keys = [];
  for await (const row of db.scan(undefined, undefined, { batchSize: 1 })) {
    keys.push(String(row.key));
    row.key.fill(255);
    if (keys.length === 1) {
      await db.clear("b");
      await db.set("bb", "bb");
    }
  }
  assert.deepEqual(keys, ["a", "b", "c", "d"]);
  const tx = db.createTransaction();
  assert.deepEqual(
    await tx.getKey(KeySelector.firstGreaterOrEqual("bb").add(1)),
    Buffer.from("c"),
  );
  assert.deepEqual(
    await tx.getKey(KeySelector.lastLessOrEqual("bb").add(-1)),
    Buffer.from("a"),
  );
  tx.cancel();
});

test("retry limits, cancellation, user errors and ambiguous commits preserve intent", async (t) => {
  const db = database(t);
  let attempts = 0;
  await assert.rejects(
    db.transact(
      () => {
        attempts++;
        throw new FDBError(1020, "conflict");
      },
      { retryLimit: 2 },
    ),
    { code: 1020 },
  );
  assert.equal(attempts, 3);
  let calls = 0;
  const unknown = () => {
    if (++calls === 1) {
      throw new FDBError(1021, "unknown");
    }
    return 5;
  };
  await assert.rejects(db.transact(unknown), {
    code: 1021,
    commitOutcome: "unknown",
    maybeCommitted: true,
  });
  assert.equal(calls, 1);
  await assert.rejects(
    db.transact(unknown, { retryUnknownResult: "false" }),
    TypeError,
  );
  assert.equal(calls, 1);
  calls = 0;
  assert.equal(await db.transact(unknown, { retryUnknownResult: true }), 5);
  const controller = new AbortController();
  const aborted = db.transact(
    async (tx) => {
      tx.set("x", "x");
      await sleep(20);
    },
    { signal: controller.signal },
  );
  controller.abort(new Error("stop"));
  await assert.rejects(aborted, /stop/);
  await assert.rejects(
    db.transact(() => {}, { signal: controller.signal }),
    /stop/,
  );
  await assert.rejects(
    db.transact(
      async (tx) => {
        tx.set("x", "x");
        await sleep(30);
      },
      { timeoutMs: 3 },
    ),
    { code: 1031, commitOutcome: "not_committed", maybeCommitted: false },
  );
  assert.equal(await db.get("x"), undefined);
  await assert.rejects(
    db.transact((tx) => tx.commit()),
    /automatically/,
  );
  const manual = db.createTransaction({ timeoutMs: 1 });
  manual.set("k", "bad");
  await sleep(10);
  await assert.rejects(manual.commit(), { code: 1031 });
  assert.equal(await db.get("k"), undefined);
});

test("in-flight timeouts and cancellations stay ambiguous and stop retries", async (t) => {
  const db = database(t);
  for (const code of [1031, 1025, 1101]) {
    const error = new FDBError(code, "interrupted", { duringCommit: true });
    assert.equal(error.commitOutcome, "unknown");
    assert(error.maybeCommitted && !error.retryable);
    let attempts = 0;
    await assert.rejects(
      db.transact(
        () => {
          attempts++;
          throw error;
        },
        { retryUnknownResult: true },
      ),
      error,
    );
    assert.equal(attempts, 1);
  }
});

test("read-only and single-use transactions have defined lifetimes", async (t) => {
  const db = database(t);
  const tr = db.createTransaction();
  const version = await tr.getReadVersion();
  assert.throws(() => tr.setReadVersion(version), { code: 2010 });
  assert.deepEqual(await tr.commit(), {
    version: -1n,
    versionstamp: undefined,
  });
  await assert.rejects(tr.get("a"), { code: 2017 });
  assert.throws(() => tr.set("a", "b"), { code: 2017 });
  const tx = db.createTransaction();
  tx.set("x", "y");
  const watch = tx.watch("x");
  tx.cancel();
  await assert.rejects(tx.commit(), { code: 1025 });
  await assert.rejects(watch.promise, { code: 1025 });
  const pending = db.createTransaction();
  const active = await db.watch("ready");
  db.close();
  db.close();
  await assert.rejects(active.promise, { code: 1101 });
  await assert.rejects(pending.getReadVersion(), { code: 1025 });
  await assert.rejects(db.get("key"), /closed/);
});

test("watches include changes between a read and commit, and ignore net-equal writes", async (t) => {
  const db = database(t);
  const tx = db.createTransaction();
  const watch = tx.watch("x");
  await db.set("x", "new");
  await db.clear("x");
  await tx.commit();
  await watch.promise;
  await db.set("x", "initial");
  const same = await db.watch("x");
  await db.transact((tr) => {
    tr.clearPrefix("x");
    tr.set("x", "initial");
  });
  assert.equal(
    await Promise.race([same.promise.then(() => true), sleep(5, false)]),
    false,
  );
  await db.set("x", "changed");
  await same.promise;
  const local = db.createTransaction(),
    inner = local.watch("x");
  local.clear("x");
  await inner.promise;
  local.cancel();
});

test("validates user keys, values, range bounds, options and mutation sizes", async (t) => {
  const db = database(t);
  const tx = db.createTransaction();
  const key = Buffer.alloc(10000, 1),
    value = Buffer.alloc(100000);
  tx.set(key, value);
  assert.throws(() => tx.set(Buffer.alloc(10001), value), {
    code: ErrorCode.keyTooLarge,
  });
  assert.throws(() => tx.set("x", Buffer.alloc(100001)), {
    code: ErrorCode.valueTooLarge,
  });
  await assert.rejects(tx.get(Buffer.of(255)), { code: 2004 });
  assert.throws(() => tx.clearRange("b", "a"), { code: 2005 });
  assert.throws(() => tx.setReadVersion(0n), { code: 2011 });
  assert.throws(() => tx.atomic("unknown", "k", "v"), TypeError);
  assert.throws(
    () => tx.setVersionstampedKey(Buffer.alloc(13), "v"),
    RangeError,
  );
  assert.throws(
    () => tx.setVersionstampedValue("k", Buffer.alloc(15, 255)),
    RangeError,
  );
  assert.throws(() => tx.set(null, "x"), TypeError);
  await assert.rejects(tx.getRange("a", "z", { limit: -1 }), RangeError);
  assert.throws(() => KeySelector.lastLessThan("a").add(0.1), RangeError);
  await tx.commit();
  assert.deepEqual(await db.get(key), value);
  const tooLarge = db.createTransaction();
  for (let i = 0; i < 101; i++) {
    tooLarge.set("chunk/" + i, value);
  }
  await assert.rejects(tooLarge.commit(), { code: 2101 });
  assert.deepEqual(await db.getPrefix("chunk/"), []);
});

test("deterministic randomized transactions match an independent ordered map", async (t) => {
  const db = database(t, { historyVersions: 8 });
  let seed = 119;
  function random(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % n;
  }
  let committed = new Map();
  const key = () => String(random(60)).padStart(2, "0");
  for (let round = 0; round < 120; round++) {
    const model = new Map(committed);
    const tx = db.createTransaction();
    for (let j = 0; j < 20; j++) {
      const k = key(),
        x = random(150),
        op = random(6);
      if (op === 0) {
        tx.clear(k);
        model.delete(k);
      } else if (op === 1) {
        const [a, b] = [k, key()].sort();
        tx.clearRange(a, b);
        for (const entry of model.keys()) {
          if (entry >= a && entry < b) {
            model.delete(entry);
          }
        }
      } else if (op === 2) {
        tx.add(k, x);
        model.set(k, (model.get(k) ?? 0) + x);
      } else {
        tx.set(k, int64(x));
        model.set(k, x);
      }
      const [lo, hi] = [key(), key()].sort(),
        limit = random(8),
        reverse = random(5) > 2;
      const actual = await tx.getRange(lo, hi, { limit, reverse });
      let expected = [...model]
        .filter(([k]) => lo <= k && k < hi)
        .sort(([a], [b]) => a.localeCompare(b));
      if (reverse) {
        expected.reverse();
      }
      if (limit) {
        expected = expected.slice(0, limit);
      }
      assert.deepEqual(
        actual.map((r) => [String(r.key), Number(readInt64(r.value))]),
        expected,
        `round ${round}, step ${j}`,
      );
    }
    if (random(5)) {
      await tx.commit();
      committed = model;
    } else {
      tx.cancel();
    }
    assert.deepEqual(
      (await db.getRange()).map((r) => [
        String(r.key),
        Number(readInt64(r.value)),
      ]),
      [...committed].sort(([a], [b]) => a.localeCompare(b)),
    );
  }
});

test("ambiguous cluster version changes are surfaced for reconciliation", async (t) => {
  const db = database(t);
  let calls = 0;
  await assert.rejects(
    db.transact(() => {
      calls++;
      throw new FDBError(1039, "cluster changed");
    }),
    (error) => error.maybeCommitted && error.retryable,
  );
  assert.equal(calls, 1);
  for (const code of [1078, 1223, 1235, 1242]) {
    const error = new FDBError(code, "retry");
    assert(error.retryable && !error.maybeCommitted);
  }
});

test("mutating a reverse scan result cannot shrink the protected interval", async (t) => {
  const db = database(t);
  await db.set("b", "one");
  const tx = db.createTransaction();
  const [row] = await tx.getRange("a", "z", { reverse: true, limit: 1 });
  row.key.fill(255);
  await db.set("b", "two");
  tx.set("marker", "changed");
  await assert.rejects(tx.commit(), { code: 1020 });
});

test("invalid file options fail early and distinguish embedded and cluster handles", async () => {
  const { openCluster } = await import("foundationdb-typescript");
  for (const options of [
    "shop",
    [],
    { path: "" },
    { path: null },
    { path: "a\0b" },
    { clusterFile: "cluster" },
  ]) {
    assert.throws(() => open(options), TypeError);
  }
  for (const options of [
    "cluster",
    [],
    { clusterFile: "" },
    { clusterFile: "a\0b" },
    { path: "shop" },
  ]) {
    assert.throws(() => openCluster(options), TypeError);
  }
});

test("duplicate commit attempts leave the successfully installed watch active", async (t) => {
  const db = database(t);
  const tx = db.createTransaction();
  const watch = tx.watch("watched");
  await tx.commit();
  await assert.rejects(tx.commit(), { code: 2017 });
  await db.set("watched", "v");
  await watch.promise;
});

test(
  "abort, timeout and close release idle transactions and pending callbacks",
  { timeout: 3000 },
  async (t) => {
    const db = database(t);
    const abort = new AbortController();
    const reason = new Error("cancel pending work");
    const manual = db.createTransaction({ signal: abort.signal });
    const watch = manual.watch("waiting");
    abort.abort(reason);
    await assert.rejects(watch.promise, reason);
    await assert.rejects(manual.commit(), reason);
    const timed = db.createTransaction({ timeoutMs: 20 });
    const pending = timed.watch("never");
    await assert.rejects(pending.promise, { code: 1031 });
    await assert.rejects(timed.get("key"), { code: 1031 });
    const never = new Promise(() => {});
    await assert.rejects(
      db.transact((tx) => {
        tx.cancel();
        return never;
      }),
      { code: 1025 },
    );
    const running = db.transact((tx) => {
      tx.set("key", "pending");
      return never;
    });
    db.close();
    await assert.rejects(running, { code: 1025 });
  },
);
