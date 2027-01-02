import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import {
  FDBError,
  ErrorCode,
  KeySelector as K,
  Subspace,
  Versionstamp,
  int64,
  readInt64,
  transactOnce,
  unpack,
  packWithVersionstamp,
  DirectoryLayer,
} from "foundationdb-typescript";

const b = (s) => Buffer.from(s);
const code = (n) => (error) => error instanceof FDBError && error.code === n;
const keys = (rows) => rows.map((row) => row.key.toString());
async function collect(source) {
  const rows = [];
  for await (const row of source) {
    rows.push(row);
  }
  return rows;
}

// Each case runs on a fresh database or an isolated test cluster.
export const contract = {
  async "orders byte keys, distinguishes empty values and takes ownership of inputs"(
    db,
  ) {
    const key = Buffer.of(0, 255),
      value = new Uint8Array([3, 4]);
    await db.transact(async (tx) => {
      tx.set(key, value);
      key.fill(1);
      value.fill(9);
      tx.set("", "");
      tx.set(Buffer.of(0), "nul");
      tx.set(Buffer.of(128), "high");
      const copy = await tx.get(Buffer.of(0, 255));
      copy.fill(2);
      assert.deepEqual(
        await tx.snapshot.get(Buffer.of(0, 255)),
        Buffer.of(3, 4),
      );
    });
    assert.equal(await db.get("missing"), undefined);
    assert.deepEqual(await db.get(""), Buffer.alloc(0));
    const rows = await db.getRange();
    assert.deepEqual(
      rows.map((r) => r.key.toString("hex")),
      ["", "00", "00ff", "80"],
    );
    rows[2].key[0] = 9;
    rows[2].value[0] = 9;
    assert.deepEqual(await db.get(Buffer.of(0, 255)), Buffer.of(3, 4));
    assert.equal((await db.getPrefix(Buffer.of(0))).length, 2);
  },

  async "resolves selectors, offsets, bounds and paged scans in both directions"(
    db,
  ) {
    await db.transact((tx) => {
      for (const k of ["a", "b", "b\0", "d", "f"]) {
        tx.set(k, k);
      }
    });
    for (const [sel, key] of [
      [K.lastLessThan("b"), "a"],
      [K.lastLessOrEqual("b"), "b"],
      [K.firstGreaterOrEqual("c"), "d"],
      [K.firstGreaterThan("b"), "b\0"],
      [K.firstGreaterThan("a").add(2), "d"],
      [K.lastLessThan("b").add(-1), ""],
    ]) {
      assert.deepEqual(await db.getKey(sel), b(key));
    }
    assert.deepEqual(await db.getKey(K.firstGreaterThan("zz")), Buffer.of(255));
    assert.deepEqual(
      keys(await db.getRange(K.firstGreaterThan("a"), K.lastLessThan("x"))),
      ["b", "b\0", "d"],
    );
    assert.deepEqual(
      keys(await db.getRange("b", "g", { reverse: true, limit: 2 })),
      ["f", "d"],
    );
    assert.deepEqual(keys(await collect(db.scan("a", "g", { batchSize: 1 }))), [
      "a",
      "b",
      "b\0",
      "d",
      "f",
    ]);
    assert.deepEqual(
      keys(
        await collect(
          db.scan("a", "g", { batchSize: 2, reverse: true, limit: 3 }),
        ),
      ),
      ["f", "d", "b\0"],
    );
    assert.deepEqual(await db.getRange("z", "a"), []);
  },

  async "merges clears, sets, range clears and dependent atomics in order"(db) {
    await db.transact((tx) => {
      for (const key of ["ra", "rb", "rc", "rd", "re"]) {
        tx.set(key, "old");
      }
    });
    await db.transact(async (tx) => {
      tx.set("rb", "discard");
      tx.clearRange("ra", "rd");
      tx.set("rc", "new");
      tx.clear("re");
      tx.add("rb", 4);
      tx.add("rb", -1);
      tx.atomic("appendIfFits", "rc", "!");
      assert.deepEqual(keys(await tx.getPrefix("r")), ["rb", "rc", "rd"]);
      assert.deepEqual(
        keys(await tx.snapshot.getPrefix("r", { reverse: true })),
        ["rd", "rc", "rb"],
      );
      assert.equal(readInt64(await tx.get("rb")), 3n);
      assert.deepEqual(await tx.get("rc"), b("new!"));
      assert.equal(await tx.get("re"), undefined);
    });
    assert.deepEqual(keys(await db.getPrefix("r")), ["rb", "rc", "rd"]);
    await db.clearRange("rb", "rd");
    assert.deepEqual(keys(await db.getPrefix("r")), ["rd"]);
  },

  async "retains a consistent snapshot and captures historical versions"(db) {
    await db.set("balance", int64(2));
    const tx = db.createTransaction();
    const version = await tx.getReadVersion();
    await db.add("balance", 3);
    assert.equal(readInt64(await tx.get("balance")), 2n);
    assert.equal((await tx.commit()).version, -1n);
    const historic = db.createTransaction();
    historic.setReadVersion(version);
    assert.equal(readInt64(await historic.get("balance")), 2n);
    historic.cancel();
    assert.equal(readInt64(await db.get("balance")), 5n);
  },

  async "conflicts on phantoms and only the observed part of a limited range"(
    db,
  ) {
    await db.set("p/b", "v");
    await db.set("p/d", "v");
    for (const [reverse, key, conflicts] of [
      [false, "p/a", true],
      [false, "p/e", false],
      [true, "p/a", false],
      [true, "p/e", true],
    ]) {
      const tx = db.createTransaction();
      assert.equal((await tx.getPrefix("p/", { limit: 1, reverse })).length, 1);
      await db.set(key, "new");
      tx.set("out", "changed");
      if (conflicts) {
        await assert.rejects(tx.commit(), code(ErrorCode.notCommitted));
      } else {
        await tx.commit();
      }
      await db.clear(key);
    }
    const empty = db.createTransaction();
    assert.deepEqual(await empty.getRange("q", "r"), []);
    await db.set("q/1", "phantom");
    empty.set("marker", "x");
    await assert.rejects(empty.commit(), code(1020));
    assert.equal(await db.get("marker"), undefined);
  },

  async "detects changes through selectors, explicit conflicts and range clears"(
    db,
  ) {
    await db.set("s3", "v");
    const reader = db.createTransaction();
    assert.deepEqual(await reader.getKey(K.firstGreaterOrEqual("s1")), b("s3"));
    await db.set("s2", "new");
    reader.set("marker", "y");
    await assert.rejects(reader.commit(), code(1020));
    for (const write of [
      (tx) => tx.addWriteConflictRange("aa", "ab"),
      (tx) => tx.clearRange("aa", "ab"),
    ]) {
      const tx = db.createTransaction();
      await tx.getReadVersion();
      tx.addReadConflictKey("aaa");
      tx.set("marker", "y");
      await db.transact(write);
      await assert.rejects(tx.commit(), code(1020));
    }
    const tx = db.createTransaction();
    await tx.get("hidden");
    await db.transact((other) => {
      other.nextWriteNoWriteConflictRange();
      other.set("hidden", "x");
    });
    tx.set("done", "y");
    await tx.commit();
  },

  async "reports independent read and write conflict intervals as owned bytes"(
    db,
  ) {
    const tx = db.createTransaction();
    try {
      tx.set("b", "value");
      tx.clearRange("d", "e");
      await tx.getRange("a", "f");
      await tx.snapshot.get("outside");
      const ranges = await tx.getReadConflictRanges();
      assert.deepEqual(ranges, [
        { begin: b("a"), end: b("b") },
        { begin: b("b\0"), end: b("d") },
        { begin: b("e"), end: b("f") },
      ]);
      ranges[0].begin.fill(0);
      assert.deepEqual((await tx.getReadConflictRanges())[0].begin, b("a"));
      assert.deepEqual(await tx.getWriteConflictRanges(), [
        { begin: b("b"), end: b("b\0") },
        { begin: b("d"), end: b("e") },
      ]);
    } finally {
      tx.cancel();
    }
  },

  async "reports only conflicting read intervals on request"(db) {
    for (const reportConflictingKeys of [true, false]) {
      const tx = db.createTransaction({ reportConflictingKeys });
      await tx.getRange("a", "d");
      await tx.get("unrelated");
      await tx.snapshot.get("snapshot");
      await tx.get("z");
      tx.set("result", "pending");
      await db.transact((other) => {
        other.clearRange("b", "e");
        other.set("snapshot", "ignored");
        other.set("z", "updated");
      });
      await assert.rejects(tx.commit(), (error) => {
        assert(code(ErrorCode.notCommitted)(error));
        assert.equal(error.commitOutcome, "not_committed");
        assert.deepEqual(
          error.conflictingRanges,
          reportConflictingKeys
            ? [
                { begin: b("a"), end: b("d") },
                { begin: b("z"), end: b("z\0") },
              ]
            : undefined,
        );
        return true;
      });
    }
    assert.equal(await db.get("result"), undefined);
  },

  async "plans adjacent scan ranges without recording a transactional read"(
    db,
  ) {
    await db.transact((tx) => {
      for (let i = 0; i < 48; i++) {
        tx.set(Buffer.of(80, i), Buffer.alloc(5000, i));
      }
    });
    const tx = db.createTransaction();
    const start = b("P"),
      end = b("Q");
    const bytes = await tx.getEstimatedRangeSizeBytes(start, end);
    assert(Number.isSafeInteger(bytes) && bytes >= 0);
    const points = await tx.snapshot.getRangeSplitPoints(start, end, 32_768);
    assert.deepEqual(points[0], start);
    assert.deepEqual(points.at(-1), end);
    assert.deepEqual(await tx.getReadConflictRanges(), []);
    const rows = [];
    for (let i = 1; i < points.length; i++) {
      assert(points[i - 1].compare(points[i]) < 0);
      rows.push(...(await tx.snapshot.getRange(points[i - 1], points[i])));
    }
    assert.deepEqual(rows, await db.getRange(start, end));
    points[0].fill(0);
    assert.deepEqual(start, b("P"));
    await db.set("P", "later");
    tx.set("result", "ok");
    await tx.commit();
    assert.equal(await db.getEstimatedRangeSizeBytes("k", "k"), 0);
    assert.deepEqual(await db.getRangeSplitPoints("k", "k", 1), [b("k")]);
    await assert.rejects(db.getEstimatedRangeSizeBytes("z", "a"), code(2005));
    await assert.rejects(db.getRangeSplitPoints("a", "b", 0), RangeError);
    await assert.rejects(tx.getRangeSplitPoints("a", "b", 1), code(2017));
  },

  async "selectors protect the empty key and include the upper sentinel when observed"(
    db,
  ) {
    await db.transact((tx) => {
      for (const key of ["", "a", "b", "c"]) {
        tx.set(key, "initial");
      }
    });
    const tx = db.createTransaction();
    assert.deepEqual(
      await tx.getRange(new K("z", false, -1), K.lastLessThan(Buffer.of(0))),
      [],
    );
    assert.deepEqual(await tx.getReadConflictRanges(), [
      { begin: b(""), end: b("z") },
    ]);
    await db.set("", "changed");
    tx.set("other", "pending");
    await assert.rejects(tx.commit(), code(ErrorCode.notCommitted));

    const upper = Buffer.of(255);
    const scan = db.createTransaction();
    assert.deepEqual(
      keys(await scan.getRange("a", K.firstGreaterThan(upper))),
      ["a", "b", "c"],
    );
    assert.deepEqual(await scan.getReadConflictRanges(), [
      { begin: b("a"), end: Buffer.of(255, 0) },
    ]);
    scan.cancel();
    for (const [selector, begin] of [
      [K.firstGreaterThan("z"), b("z\0")],
      [K.firstGreaterOrEqual(upper), upper],
      [K.firstGreaterThan(upper), undefined],
    ]) {
      const read = db.createTransaction();
      assert.deepEqual(await read.getKey(selector), upper);
      assert.deepEqual(
        await read.getReadConflictRanges(),
        begin ? [{ begin, end: Buffer.of(255, 0) }] : [],
      );
      read.cancel();
    }
  },

  async "crossed and offset selectors protect the observed range, including empty results"(
    db,
  ) {
    await db.transact((tx) => {
      for (const key of "bdfh") {
        tx.set(key, key);
      }
    });
    for (const [begin, end, reverse, limit, expected] of [
      [new K("c", false, 3), new K("d", false, 2), false, 2, ["c", "d"]],
      [new K("i", false, 2), new K("c", false, -2), false, 2, []],
      [new K("a", false, 2), new K("b", true, 3), true, 1, ["a", "f\0"]],
      [new K("e", true, -2), new K("c", true, -1), true, 2, ["c\0", "e\0"]],
      [new K("e", true, -2), new K("c", true, -1), false, 2, ["", "e\0"]],
    ]) {
      const tx = db.createTransaction();
      try {
        await tx.getRange(begin, end, { limit, reverse });
        assert.deepEqual(
          (await tx.getReadConflictRanges()).flatMap((r) => [
            String(r.begin),
            String(r.end),
          ]),
          expected,
        );
      } finally {
        tx.cancel();
      }
    }
  },

  async "snapshot reads and overwritten keys avoid spurious conflicts"(db) {
    const tx = db.createTransaction();
    await tx.snapshot.get("k");
    await tx.snapshot.getRange("k", "l");
    tx.set("owned", "1");
    assert.deepEqual(await tx.get("owned"), b("1"));
    tx.addReadConflictKey("owned");
    await db.transact((other) => {
      other.set("k", "changed");
      other.set("owned", "2");
    });
    tx.set("result", "ok");
    await tx.commit();
    assert.deepEqual(await db.get("owned"), b("1"));
  },

  async "selector conflicts follow separate reads around pending clears"(db) {
    await db.transact((tx) => {
      for (const k of "acegikmo") {
        tx.set(k, k);
      }
    });
    const reverse = db.createTransaction();
    reverse.clearRange("c", "n");
    reverse.clear("b");
    assert.deepEqual(
      await reverse.getRange(new K("a", true, 4), new K("j", false, 3), {
        reverse: true,
        limit: 3,
      }),
      [],
    );
    assert.deepEqual(await reverse.getReadConflictRanges(), [
      { begin: b("a\0"), end: b("b") },
      { begin: b("b\0"), end: b("c") },
      { begin: b("n"), end: Buffer.of(255) },
    ]);
    await db.set("p", "concurrent");
    await assert.rejects(reverse.commit(), code(1020));
    await db.clear("p");

    const forward = db.createTransaction();
    forward.clear("c");
    forward.clearRange("e", "k");
    const rows = await forward.getRange(
      new K("h", false, -1),
      new K("f", true, 4),
    );
    assert.deepEqual(keys(rows), ["a", "k", "m", "o"]);
    assert.deepEqual((await forward.getReadConflictRanges()).at(-1), {
      begin: b("k"),
      end: b("o\0"),
    });
    await db.set("p", "outside");
    await forward.commit();
  },

  async "a limited selector read counts stored rows hidden by individual clears"(
    db,
  ) {
    await db.transact((tx) => {
      for (const k of "acegikmo") {
        tx.set(k, k);
      }
    });
    for (const limit of [0, 1, 2]) {
      const tx = db.createTransaction();
      tx.clear("c");
      tx.clear("e");
      assert.deepEqual(
        await tx.getRange(new K("d", true, -1), new K("f", true, -1), {
          limit,
        }),
        [],
      );
      const [first] = await tx.getReadConflictRanges();
      assert.deepEqual(first.begin, b(limit === 1 ? "" : "d\0"));
      tx.cancel();
    }
  },

  async "retries a conflicted callback and discards all writes from the first attempt"(
    db,
  ) {
    let calls = 0;
    const value = await db.transact(async (tx) => {
      const n = Number((await tx.get("retry"))?.toString() ?? 0);
      tx.set("attempt/" + ++calls, "yes");
      if (calls === 1) {
        await db.set("retry", "4");
      }
      tx.set("retry", String(n + 1));
      return n + 1;
    });
    assert.equal(value, 5);
    assert.equal(calls, 2);
    assert.equal(await db.get("attempt/1"), undefined);
    assert.deepEqual(await db.get("attempt/2"), b("yes"));
    await assert.rejects(
      db.transact(async (tx) => {
        tx.set("rollback", "x");
        throw new Error("user error");
      }),
      /user error/,
    );
    assert.equal(await db.get("rollback"), undefined);
  },

  async "competing requests share one receipt and the winning result"(db) {
    const key = b("receipt");
    const first = transactOnce(db, key, async (tx) => {
      tx.add("sum", 1);
      key.fill(0);
      const winner = await transactOnce(db, "receipt", (other) => {
        other.add("sum", 7);
        other.nextWriteNoWriteConflictRange();
        return "winner";
      });
      assert.deepEqual(winner, { result: b("winner"), replayed: false });
      winner.result.fill(0);
      return "other";
    });
    assert.deepEqual(await first, { result: b("winner"), replayed: true });
    assert.equal(readInt64(await db.get("sum")), 7n);
    assert.deepEqual(await db.get("receipt"), b("winner"));
  },

  async "a failed request leaves its receipt free and empty results replay"(
    db,
  ) {
    await assert.rejects(
      transactOnce(db, "receipt", (tx) => {
        tx.add("sum", 1);
        throw new Error("stop");
      }),
      /stop/,
    );
    assert.equal(await db.get("receipt"), undefined);
    const first = await transactOnce(db, "receipt", (tx) => tx.add("sum", 3));
    assert.deepEqual(first, { result: b(""), replayed: false });
    const repeat = await transactOnce(db, "receipt", assert.fail);
    assert.deepEqual(repeat, { result: b(""), replayed: true });
    assert.equal(readInt64(await db.get("sum")), 3n);
  },

  async "applies atomic mutations at commit with FoundationDB operand widths"(
    db,
  ) {
    await Promise.all(Array.from({ length: 16 }, () => db.add("sum", 1)));
    assert.equal(readInt64(await db.get("sum")), 16n);
    const cases = [
      ["add", "ffff", "01", "00"],
      ["add", "ff", "0101", "0002"],
      ["bitAnd", undefined, "f00f", "f00f"],
      ["bitAnd", "ff", "ff01", "ff00"],
      ["bitOr", "ff", "0001", "ff01"],
      ["bitXor", "0ff0", "ffff", "f00f"],
      ["min", undefined, "ff", "ff"],
      ["min", "ff", "0101", "ff00"],
      ["max", "0010", "ff", "ff"],
      ["max", "80", "7f", "80"],
      ["byteMin", "ff", "0101", "0101"],
      ["byteMax", "01", "0100", "0100"],
      ["appendIfFits", "0100", "ff", "0100ff"],
      ["compareAndClear", "abcd", "ab", "abcd"],
      ["compareAndClear", "abcd", "abcd", undefined],
      ["compareAndClear", undefined, "", undefined],
      ["add", "aabb", "", ""],
    ];
    await db.transact((tx) => {
      for (const [i, [, base]] of cases.entries()) {
        if (base !== undefined) {
          tx.set("op/" + i, Buffer.from(base, "hex"));
        }
      }
    });
    await db.transact((tx) => {
      for (const [i, [op, , val]] of cases.entries()) {
        tx.atomic(op, "op/" + i, Buffer.from(val, "hex"));
      }
    });
    for (const [i, [op, , , expected]] of cases.entries()) {
      assert.equal((await db.get("op/" + i))?.toString("hex"), expected, op);
    }
    await db.set("big", Buffer.alloc(100000, 1));
    await db.atomic("appendIfFits", "big", "x");
    assert.equal((await db.get("big")).length, 100000);
  },

  async "transaction sizes account for conflict ranges and enforce a custom ceiling"(
    db,
  ) {
    const tx = db.createTransaction({ sizeLimit: 128 });
    const before = await tx.getApproximateSize();
    await tx.snapshot.get("unused");
    assert.equal(await tx.getApproximateSize(), before);
    await tx.get("read-" + "k".repeat(64));
    assert((await tx.getApproximateSize()) > before + 128);
    tx.set("result", "v");
    await assert.rejects(tx.commit(), code(ErrorCode.transactionTooLarge));
    assert.equal(await db.get("result"), undefined);
    await db.transact((tx) => tx.set("a", "v"), { sizeLimit: 128 });
    assert.throws(() => db.createTransaction({ sizeLimit: 31 }), RangeError);
  },

  async "earlier versions stay readable beside a pending stamped key"(db) {
    const logs = new Subspace(["events"]);
    const key = logs.packWithVersionstamp([Versionstamp.incomplete()]);
    await db.transact((tx) => tx.setVersionstampedKey(key, "old"));
    const [old] = await db.getPrefix(logs.prefix);
    const tx = db.createTransaction();
    await tx.getReadVersion();
    tx.setVersionstampedKey(key, "new");
    assert.equal(String(await tx.get(old.key)), "old");
    await tx.commit();
    assert.equal((await db.getPrefix(logs.prefix)).length, 2);
  },

  async "reports pending stamp ranges and restores reads inside subsequent clears"(
    db,
  ) {
    const space = new Subspace(["events"]);
    const input = space.packWithVersionstamp([Versionstamp.incomplete(42)]);
    const tx = db.createTransaction();
    const version = await tx.getReadVersion();
    tx.setVersionstampedKey(input, "event");
    const lower = Buffer.alloc(10);
    lower.writeBigUInt64BE(version + 1n);
    const expected = {
      begin: space.pack([Versionstamp.complete(lower, 42)]),
      end: Buffer.concat([input.subarray(0, -4), Buffer.of(0)]),
    };
    const ranges = await tx.getWriteConflictRanges();
    assert.deepEqual(ranges, [expected]);
    ranges[0].begin.fill(255);
    assert.deepEqual(await tx.getWriteConflictRanges(), [expected]);
    const at = (n) =>
      space.pack([Versionstamp.complete(Buffer.alloc(10, n), 42)]);
    tx.clearRange(at(3), at(7));
    tx.clear(at(8));
    assert.deepEqual(await tx.getRange(at(3), at(7)), []);
    assert.equal(await tx.get(at(8)), undefined);
    tx.clearPrefix(space.prefix);
    assert.deepEqual(await tx.getPrefix(space.prefix), []);
    await tx.commit();
    assert.deepEqual(await db.getPrefix(space.prefix), []);
  },

  async "a failed versionstamp read prevents commit even after a later clear"(
    db,
  ) {
    const value = packWithVersionstamp([Versionstamp.incomplete()]);
    const key = packWithVersionstamp([Versionstamp.incomplete()], "log/");
    for (const read of [
      (tx) => tx.get("k"),
      (tx) => tx.snapshot.getRange(),
      (tx) => tx.getPrefix("log/"),
      (tx) => tx.getKey("k"),
      (tx) => {
        tx.set("k", "override");
        return tx.get("k");
      },
    ]) {
      const tx = db.createTransaction();
      tx.set("marker", "pending");
      tx.setVersionstampedValue("k", value);
      tx.setVersionstampedKey(key, "event");
      await assert.rejects(read(tx), code(ErrorCode.accessedUnreadable));
      tx.clear("k");
      tx.set("k", "new");
      assert.equal(String(await tx.get("k")), "new");
      await assert.rejects(tx.commit(), code(ErrorCode.accessedUnreadable));
      assert.deepEqual(await db.getRange(), []);
    }
    await db.transact(async (tx) => {
      tx.setVersionstampedValue("k", value);
      tx.clear("k");
      tx.set("k", "override");
      assert.equal(String(await tx.get("k")), "override");
    });
    assert.equal(String(await db.get("k")), "override");
  },

  async "uses one commit stamp for nested tuple keys and values"(db) {
    const logs = new Subspace(["log"], Buffer.of(3, 0));
    const { version, versionstamp } = await db.transactWithVersion((tx) => {
      tx.setVersionstampedKey(
        logs.packWithVersionstamp([[Versionstamp.incomplete(65535)]]),
        "entry",
      );
      tx.setVersionstampedValue(
        "stamp",
        packWithVersionstamp(["head", Versionstamp.incomplete(12)]),
      );
    });
    assert.equal(versionstamp.readBigUInt64BE(), version);
    const [row] = await db.getPrefix(logs.prefix);
    const [[keyStamp]] = logs.unpack(row.key);
    const [, valueStamp] = unpack(await db.get("stamp"));
    assert.deepEqual(keyStamp.transactionVersion, versionstamp);
    assert.deepEqual(valueStamp.transactionVersion, versionstamp);
    assert.equal(valueStamp.userVersion, 12);
    assert.equal(keyStamp.userVersion, 65535);
  },

  async "watches value changes, ignores equal writes and supports cancellation"(
    db,
  ) {
    await db.set("watched", "a");
    const { watch, value } = await db.getAndWatch("watched");
    assert.deepEqual(value, b("a"));
    await db.set("watched", "a");
    assert.equal(
      await Promise.race([watch.promise.then(() => true), sleep(15, false)]),
      false,
    );
    await db.clear("watched");
    await watch.promise;
    const other = await db.watch("never");
    other.cancel();
    await assert.rejects(other.promise, code(ErrorCode.operationCancelled));
    const newWatch = await db.transact((tx) => {
      tx.set("added", "a");
      return tx.watch("added");
    });
    await db.set("added", "b");
    await newWatch.promise;
  },

  async "installs a watch atomically with a set or clear"(db) {
    const set = await db.setAndWatch("item", "ready");
    assert.deepEqual(await db.get("item"), b("ready"));
    await db.set("item", "ready");
    assert.equal(
      await Promise.race([set.promise.then(() => true), sleep(10, false)]),
      false,
    );
    const cleared = await db.clearAndWatch("item");
    await set.promise;
    assert.equal(await db.get("item"), undefined);
    await db.set("item", "");
    await cleared.promise;
  },

  async "watches receive the commit failure or transaction cancellation"(db) {
    const tx = db.createTransaction();
    await tx.get("read");
    const watch = tx.watch("observe");
    tx.set("write", "pending");
    await db.set("read", "changed");
    await assert.rejects(tx.commit(), code(1020));
    await assert.rejects(watch.promise, code(1020));
    const cancelled = db.createTransaction();
    const pending = cancelled.watch("observe");
    cancelled.cancel();
    await assert.rejects(pending.promise, code(1025));
    assert.equal(await db.get("write"), undefined);
  },

  async "moves directory trees by metadata, partitions children and clears recursively"(
    db,
  ) {
    const layer = new DirectoryLayer();
    const dir = await layer.createOrOpen(db, ["shop", "buyers"], {
      layer: "v1",
    });
    await db.set(dir.pack([42]), "Ada");
    const partition = await layer.create(db, "org", { layer: "partition" });
    assert.throws(() => partition.pack([1]), /partition/);
    const tenants = await partition.createOrOpen(db, "people");
    await db.set(tenants.pack([42]), "Ada");
    await assert.rejects(
      layer.move(db, ["shop", "buyers"], ["org", "buyers"]),
      /partition/,
    );
    await layer.move(db, "shop", "store");
    const moved = await layer.open(db, ["store", "buyers"], { layer: "v1" });
    assert.deepEqual(moved.prefix, dir.prefix);
    assert.deepEqual(await db.get(moved.pack([42])), b("Ada"));
    await layer.remove(db, "store");
    assert.equal(await db.get(dir.pack([42])), undefined);
    assert.deepEqual(await partition.list(db), ["people"]);
    await partition.remove(db);
    assert.equal(await db.get(tenants.pack([42])), undefined);
  },

  async "overlapping manual and automatic directory allocations conflict in either commit order"(
    db,
  ) {
    for (const manualFirst of [true, false]) {
      for (const suffix of ["", "child"]) {
        const id = String(manualFirst) + suffix;
        const layer = new DirectoryLayer({
          nodePrefix: "n/" + id + "/",
          contentPrefix: "d/" + id + "/",
          allowManualPrefixes: true,
        });
        await layer.create(db, "bootstrap", {
          prefix: "bootstrap/" + id + "/",
        });
        const a = db.createTransaction();
        const b = db.createTransaction();
        const automatic = await layer.create(a, "automatic");
        const prefix = Buffer.concat([automatic.prefix, Buffer.from(suffix)]);
        await layer.create(b, "manual", { prefix });
        const [first, second] = manualFirst ? [b, a] : [a, b];
        await first.commit();
        await assert.rejects(second.commit(), code(1020));
        assert.equal(await layer.exists(db, "manual"), manualFirst);
        assert.equal(await layer.exists(db, "automatic"), !manualFirst);
      }
    }
  },

  async "relative directory operations preserve partition and path boundaries"(
    db,
  ) {
    const layer = new DirectoryLayer();
    const dir = await layer.create(db, "org", { layer: "partition" });
    const user = await dir.create(db, ["people", "Ada"], { layer: "v1" });
    await db.set(user.pack(["city"]), "Oslo");
    assert.deepEqual(await dir.list(db, "people"), ["Ada"]);
    assert(await dir.exists(db, ["people", "Ada"]));
    const moved = await dir.move(db, ["people", "Ada"], "owner");
    assert.deepEqual(moved.path, ["org", "owner"]);
    assert.equal(await user.exists(db), false);
    assert.deepEqual(await db.get(moved.pack(["city"])), b("Oslo"));
    await dir.remove(db, "people");
    assert.equal(await dir.removeIfExists(db, "people"), false);
    assert.equal(await moved.removeIfExists(db), true);
    assert.deepEqual(await dir.list(db), []);
    assert(await dir.exists(db));
    assert.equal(await db.get(user.pack(["city"])), undefined);
  },
};
