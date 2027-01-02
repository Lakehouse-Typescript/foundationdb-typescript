import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = mkdtempSync(join(tmpdir(), "foundationdb-consumer-"));
const run = (program, args) =>
  execFileSync(program, args, {
    cwd: root,
    encoding: "utf8",
    env: { ...process.env, NODE_PATH: "" },
  });
try {
  const [archive] = JSON.parse(
    execFileSync(
      "npm",
      ["pack", "--ignore-scripts", "--json", "--pack-destination", root],
      { encoding: "utf8" },
    ),
  );
  assert(
    archive.files.every(({ path }) =>
      /^(dist\/|examples\/|README.md$|GUIDE.md$|FEATURES.md$|LICENSE$|package.json$)/.test(
        path,
      ),
    ),
    "Unexpected package files",
  );
  assert.ok(archive.files.some(({ path }) => path === "LICENSE"));
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  run("npm", [
    "install",
    "--no-audit",
    "--no-fund",
    "--prefer-offline",
    "./" + archive.filename,
    "@types/node@22",
  ]);
  writeFileSync(
    join(root, "consumer.mts"),
    `
import assert from "node:assert/strict";
import { Database, open, openCluster, directory, type Transaction, type ReadTransaction, type KeyValue, type OpenOptions, readInt64, int64, Versionstamp } from "foundationdb-typescript";
import { pack, unpack, type Tuple } from "foundationdb-typescript/tuple";
const options:OpenOptions = {path:"consumer.sqlite"};
{
  using db: Database = open(options);
  const dir = await directory.createOrOpen(db, ["test","records"]);
  const key: Tuple = [1,"city"];
  const {version,versionstamp,result} = await db.transactWithVersion(async (tx: Transaction)=>{
    const snapshot: ReadTransaction = tx.snapshot;
    tx.set(dir.pack(key),"Oslo");
    tx.setVersionstampedKey(dir.packWithVersionstamp(["events",Versionstamp.incomplete()]),pack(["created"]));
    tx.set("counter",int64(1));
    const rows: KeyValue[] = await snapshot.getPrefix(dir.pack([1]));
    return rows[0]!.value.toString();
  });
  assert.equal(result,"Oslo");
  assert.equal(versionstamp?.readBigUInt64BE(),version);
  const child = await dir.create(db, "child");
  assert(await dir.exists(db,"child"));
  const watcher = await db.setAndWatch(child.pack([1]),"ready");
  const cleared = await db.clearAndWatch(child.pack([1]));
  await watcher.promise;
  cleared.cancel();
  await child.removeIfExists(db);
  const size: number = await db.getEstimatedRangeSizeBytes();
  assert(size>0);
  await db.transact(async tx=>{
    const points: Buffer[] = await tx.snapshot.getRangeSplitPoints("a","z",4096);
    assert(points.length>=2);
  },{reportConflictingKeys:true});
  assert.deepEqual(unpack(pack(key)),key);
  assert.throws(()=>openCluster(),/optional foundationdb/);
}
{
  using db=Database.open(options);
  using tx=db.createTransaction();
  assert.equal(readInt64((await tx.get("counter"))!),1n);
  tx.set("town","Oslo");
  await tx.commit();
}
`,
  );
  run(resolve("node_modules/.bin/tsc"), [
    "--strict",
    "--target",
    "ES2023",
    "--module",
    "NodeNext",
    "--types",
    "node",
    "--noUncheckedIndexedAccess",
    "--exactOptionalPropertyTypes",
    "consumer.mts",
  ]);
  run(process.execPath, ["consumer.mjs"]);
  for (const name of ["foundationdb-ts", "foundationdb-typescript"]) {
    const output = run(join(root, "node_modules", ".bin", name), [
      "--db",
      "consumer.sqlite",
      "get",
      "town",
    ]);
    assert.equal(output, '"Oslo"\n');
  }
  const example = run(process.execPath, [
    "node_modules/foundationdb-typescript/examples/transfers.mjs",
  ]);
  assert.equal(example, "Ada 70\nBen 30\npay-42 moved 30 from Ada to Ben\n");
  console.log(
    `Installed ${archive.filename} (${archive.size} bytes). Declarations, ESM imports, optional peer, both commands and example passed.`,
  );
} finally {
  rmSync(root, { recursive: true, force: true });
}
