import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import {
  applyPage,
  ErrorCode,
  int64,
  open,
  PageGapError,
  readInt64,
} from "foundationdb-typescript";

const checkpoint = "next";
const page = (start, ...rows) => ({ checkpoint, start, rows });
const add = (tx, rows) =>
  tx.add(
    "sum",
    rows.reduce((total, n) => total + n, 0),
  );

test("resume a file after a lost acknowledgement and apply only the remaining suffix", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "fdb-pages-"));
  const path = join(dir, "store");
  t.after(() => rm(dir, { recursive: true, force: true }));
  let db = open({ path });
  let version;
  try {
    assert.deepEqual(await applyPage(db, page(0n, 2, 5), add), {
      next: 2n,
      applied: 2,
    });
    version = await db.transact((tx) => tx.getReadVersion());
  } finally {
    db.close();
  }
  db = open({ path });
  try {
    assert.deepEqual(await applyPage(db, page(0n, 2, 5), assert.fail), {
      next: 2n,
      applied: 0,
    });
    assert.equal(await db.transact((tx) => tx.getReadVersion()), version);
    assert.deepEqual(
      await applyPage(db, page(1n, 5, 8, 3), (tx, rows, position) => {
        assert.equal(position, 2n);
        assert.deepEqual(rows, [8, 3]);
        add(tx, rows);
      }),
      { next: 4n, applied: 2 },
    );
    assert.deepEqual(await applyPage(db, page(0n, 2), assert.fail), {
      next: 4n,
      applied: 0,
    });
    assert.deepEqual(await applyPage(db, page(4n), assert.fail), {
      next: 4n,
      applied: 0,
    });
    assert.equal(readInt64(await db.get("sum")), 18n);
    assert.equal(readInt64(await db.get(checkpoint)), 4n);
  } finally {
    db.close();
  }
});

test("a conflict retries against the winning checkpoint and recomputes its overlap", async (t) => {
  const db = open();
  t.after(() => db.close());
  const attempts = [];
  const result = await applyPage(
    db,
    page(0n, 1, 2, 3),
    async (tx, rows, position) => {
      attempts.push([rows, position]);
      add(tx, rows);
      if (position === 0n) {
        await applyPage(db, page(0n, 1, 2), add);
      }
    },
  );
  assert.deepEqual(attempts, [
    [[1, 2, 3], 0n],
    [[3], 2n],
  ]);
  assert.deepEqual(result, { next: 3n, applied: 1 });
  assert.equal(readInt64(await db.get("sum")), 6n);
});

test("a race for the same page commits an atomic mutation once", async (t) => {
  const db = open();
  t.after(() => db.close());
  const write = () => applyPage(db, page(0n, 99), add);
  const results = await Promise.all([write(), write(), write()]);
  assert.deepEqual(results.map((x) => x.applied).sort(), [0, 0, 1]);
  assert.equal(readInt64(await db.get("sum")), 99n);
});

test("failed effects, cancellation and transaction size limits leave the checkpoint unchanged", async (t) => {
  const db = open();
  t.after(() => db.close());
  const reason = new Error("interrupted");
  await assert.rejects(
    applyPage(db, page(0n, 1), (tx, rows) => {
      add(tx, rows);
      throw reason;
    }),
    reason,
  );
  const controller = new AbortController();
  await assert.rejects(
    applyPage(
      db,
      page(0n, 1),
      (tx, rows) => {
        add(tx, rows);
        controller.abort(reason);
      },
      { signal: controller.signal },
    ),
    reason,
  );
  await assert.rejects(applyPage(db, page(0n, 1), add, { sizeLimit: 32 }), {
    code: ErrorCode.transactionTooLarge,
  });
  assert.deepEqual(await db.getRange(), []);
  await applyPage(db, page(0n, 1), add);
  assert.equal(readInt64(await db.get("sum")), 1n);
});

test("gaps, malformed checkpoints and invalid page positions fail before effects", async (t) => {
  const db = open();
  t.after(() => db.close());
  let called = false;
  const effect = () => {
    called = true;
  };
  await assert.rejects(applyPage(db, page(4n, 1), effect), (error) => {
    assert.ok(error instanceof PageGapError);
    assert.equal(error.expected, 0n);
    assert.equal(error.received, 4n);
    return true;
  });
  for (const start of [0, -1n, "4", 1n << 63n, (1n << 63n) - 1n]) {
    await assert.rejects(applyPage(db, page(start, 2), effect), RangeError);
  }
  await assert.rejects(
    applyPage(db, { ...page(0n), rows: {} }, effect),
    TypeError,
  );
  for (const bytes of [
    Buffer.alloc(0),
    Buffer.alloc(7),
    Buffer.alloc(9),
    int64(-1),
  ]) {
    await db.set(checkpoint, bytes);
    await assert.rejects(applyPage(db, page(0n, 1), effect), RangeError);
    assert.deepEqual(await db.get(checkpoint), bytes);
  }
  assert.equal(called, false);
});

test("high offsets, caller-owned buffers and page arrays remain exact during retries", async (t) => {
  const db = open();
  t.after(() => db.close());
  const top = (1n << 63n) - 1n;
  await db.set(checkpoint, int64(top - 2n));
  const key = Buffer.from(checkpoint);
  const batch = { checkpoint: key, start: top - 3n, rows: [8, 1, 2] };
  const run = applyPage(db, batch, async (tx, rows, position) => {
    assert.equal(position, top - 2n);
    assert.deepEqual(rows, [1, 2]);
    add(tx, rows);
  });
  key.fill(0);
  batch.rows[1] = 999;
  assert.deepEqual(await run, { next: top, applied: 2 });
  assert.equal(readInt64(await db.get(checkpoint)), top);
  assert.equal(readInt64(await db.get("sum")), 3n);
});
