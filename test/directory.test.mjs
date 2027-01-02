import assert from "node:assert/strict";
import test from "node:test";
import {
  DirectoryError,
  DirectoryLayer,
  directory,
  open,
  pack,
} from "foundationdb-typescript";

function database(t) {
  const db = open();
  t.after(() => db.close());
  return db;
}

test("sibling creation, transactional writes, ordered children and recursive removal", async (t) => {
  const db = database(t);
  const [a, b, c] = await db.transact(async (tx) => {
    const children = await Promise.all(
      ["β", "a", "β"].map((name) => directory.createOrOpen(tx, ["root", name])),
    );
    children.forEach((dir, i) => tx.set(dir.pack([i]), String(i)));
    return children;
  });
  assert.deepEqual(a.prefix, c.prefix);
  assert.notDeepEqual(a.prefix, b.prefix);
  assert.deepEqual(await directory.list(db, "root"), ["a", "β"]);
  assert.deepEqual(await directory.list(db), ["root"]);
  assert.equal(String(await db.get(a.pack([2]))), "2");
  await assert.rejects(
    db.transact(async (tx) => {
      await directory.remove(tx, "root");
      throw new Error("rollback");
    }),
    /rollback/,
  );
  assert(await directory.exists(db, a.path));
  assert(await directory.removeIfExists(db, "root"));
  assert.equal(await directory.removeIfExists(db, "root"), false);
  assert.equal(await db.get(a.pack([2])), undefined);
  assert.deepEqual(await directory.list(db), []);
});

test("distinct prefixes under contention, shared opens and window advancement", async (t) => {
  const db = database(t);
  const duplicates = await Promise.all(
    Array.from({ length: 15 }, () => directory.createOrOpen(db, "common")),
  );
  assert.equal(
    new Set(duplicates.map((d) => d.prefix.toString("hex"))).size,
    1,
  );
  const dirs = [];
  for (let i = 0; i < 5; i++) {
    dirs.push(
      ...(await Promise.all(
        Array.from({ length: 20 }, (_, j) =>
          directory.createOrOpen(db, ["common", String(20 * i + j)]),
        ),
      )),
    );
  }
  assert.equal(new Set(dirs.map((d) => d.prefix.toString("hex"))).size, 100);
  assert.equal((await duplicates[0].list(db)).length, 100);
  const old = dirs[0].prefix;
  await dirs[0].remove(db);
  const fresh = await directory.create(db, dirs[0].path);
  assert.notDeepEqual(old, fresh.prefix);
});

test("validates layers, move boundaries, missing parents and root operations", async (t) => {
  const db = database(t);
  const first = await directory.create(db, "a", { layer: "customers" });
  await directory.create(db, "b");
  await assert.rejects(directory.create(db, "a"), DirectoryError);
  await assert.rejects(directory.open(db, "missing"), DirectoryError);
  await assert.rejects(directory.open(db, "a", { layer: "other" }), /mismatch/);
  await assert.rejects(first.moveTo(db, "b"), /exists/);
  await assert.rejects(first.moveTo(db, ["missing", "c"]), /exist/);
  assert.throws(() => first.moveTo(db, ["a", "child"]), /inside/);
  await assert.rejects(directory.remove(db, []), DirectoryError);
  assert.throws(() => directory.open(db, []), DirectoryError);
  assert.throws(() => directory.open(db, [1]), TypeError);
  assert.throws(() => directory.open(db, new Array(1)), TypeError);
  const newDir = await first.moveTo(db, ["b", "c"]);
  assert.deepEqual(newDir.prefix, first.prefix);
  assert.deepEqual(newDir.path, ["b", "c"]);
  assert.equal(await directory.exists(db, ["a"]), false);
  assert.equal(await directory.exists(db), true);
});

test("manual prefixes conflict with ancestors, descendants and reserved nodes", async (t) => {
  const db = database(t);
  const layer = new DirectoryLayer({
    nodePrefix: "meta/",
    contentPrefix: "data/",
    allowManualPrefixes: true,
  });
  const d = await layer.create(db, "m", { prefix: "fixed/" });
  assert.equal(String(d.prefix), "fixed/");
  for (const prefix of [
    "fixed",
    "fixed/",
    "fixed/name",
    "meta",
    "meta/",
    "meta/sub",
    "",
  ]) {
    await assert.rejects(layer.create(db, "other", { prefix }), DirectoryError);
  }
  await assert.rejects(directory.create(db, "d", { prefix: "x" }), /manual/);
  assert(
    (await layer.create(db, "other")).prefix
      .subarray(0, 5)
      .equals(Buffer.from("data/")),
  );
});

test("partition roots isolate child names and inner directory moves", async (t) => {
  const db = database(t);
  const p = await directory.create(db, "p", { layer: "partition" });
  await p.createOrOpen(db, ["a", "b"]);
  await p.createOrOpen(db, ["a", "d"]);
  await directory.move(db, ["p", "a", "b"], ["p", "c"]);
  assert.deepEqual(await p.list(db), ["a", "c"]);
  const q = await p.moveTo(db, "q");
  assert.deepEqual(await q.list(db), ["a", "c"]);
  for (const f of [
    () => q.prefix,
    () => q.range(),
    () => q.unpack(Buffer.of(0)),
    () => q.subspace([1]),
  ]) {
    assert.throws(f, DirectoryError);
  }
  assert.equal(await directory.exists(db, ["p", "c"]), false);
});

test("honors the shared version record and rejects incompatible writers", async (t) => {
  const db = database(t);
  const node = Buffer.of(254);
  const key = pack([node, Buffer.from("version")], node);
  await directory.create(db, "one");
  assert.equal((await db.get(key)).toString("hex"), "010000000000000000000000");
  const newer = Buffer.alloc(12);
  newer.writeUInt32LE(1);
  newer.writeUInt32LE(1, 4);
  await db.set(key, newer);
  assert.deepEqual(await directory.list(db), ["one"]);
  await assert.rejects(directory.create(db, "two"), /version/);
  newer.writeUInt32LE(2);
  await db.set(key, newer);
  await assert.rejects(directory.list(db), /version/);
  await assert.rejects(directory.exists(db), /version/);
});

test("directory creation captures paths, layers, and prefixes before asynchronous work", async (t) => {
  const db = database(t);
  const layer = new DirectoryLayer({ allowManualPrefixes: true });
  const options = { layer: Buffer.from("v1"), prefix: Buffer.from("data/") };
  const path = ["one"];
  const pending = layer.create(db, path, options);
  options.layer.fill(0);
  options.prefix.fill(0);
  path[0] = "changed";
  const dir = await pending;
  assert.deepEqual(dir.path, ["one"]);
  assert.equal(String(dir.prefix), "data/");
  assert.equal(String(dir.layer), "v1");
  assert.deepEqual(
    (await layer.open(db, "one", { layer: "v1" })).prefix,
    dir.prefix,
  );
});
