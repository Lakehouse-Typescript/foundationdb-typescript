import assert from "node:assert/strict";
import { execFile, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { open, readInt64 } from "foundationdb-typescript";

function temporary(t) {
  const dir = mkdtempSync(join(tmpdir(), "fdb-ts-local-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return join(dir, "database.sqlite");
}
const childArgs = (path, body) => [
  "--input-type=module",
  "-e",
  `
import {open,int64,readInt64} from 'foundationdb-typescript';
const db=open({path:process.argv[1]});
${body}`,
  path,
];

test(
  "separate file handles see consistent versions, conflicts and short-lived changes",
  { timeout: 5000 },
  async (t) => {
    const path = temporary(t);
    const a = open({ path, watchPollMs: 30 }),
      b = open({ path });
    try {
      await a.set("account", "10");
      const tx = a.createTransaction();
      assert.equal(String(await tx.get("account")), "10");
      await b.set("account", "18");
      assert.equal(String(await tx.get("account")), "10");
      tx.set("log", "invalid");
      await assert.rejects(tx.commit(), { code: 1020 });
      const watch = await a.watch("flash");
      await b.set("flash", "temp");
      await b.clear("flash");
      await watch.promise;
      assert.equal(await b.get("log"), undefined);
    } finally {
      a.close();
      b.close();
    }
    const reopened = open({ path });
    try {
      assert.equal(String(await reopened.get("account")), "18");
    } finally {
      reopened.close();
    }
  },
);

test(
  "a committed transaction survives abrupt process exit and an open transaction is discarded",
  { timeout: 10000 },
  async (t) => {
    const path = temporary(t);
    const child = spawn(
      process.execPath,
      childArgs(
        path,
        `
    await db.transact(tx=>{tx.set("one","committed"); tx.set("two","committed")});
    const tx=db.createTransaction();
    tx.clear("one");tx.set("two","uncommitted");tx.set("three","uncommitted");
    process.stdout.write("ready");
    setInterval(()=>{},1000);
  `,
      ),
    );
    t.after(() => {
      if (child.exitCode === null && child.signalCode === null)
        child.kill("SIGKILL");
    });
    const end = once(child, "exit");
    const started = await Promise.race([once(child.stdout, "data"), end]);
    assert.equal(String(started[0]), "ready");
    child.kill("SIGKILL");
    await end;
    const db = open({ path });
    try {
      assert.deepEqual(
        (await db.getRange()).map((row) => [
          String(row.key),
          String(row.value),
        ]),
        [
          ["one", "committed"],
          ["two", "committed"],
        ],
      );
    } finally {
      db.close();
    }
  },
);

test(
  "four independent writers preserve read-modify-write increments across restarts",
  { timeout: 20000 },
  async (t) => {
    const path = temporary(t);
    open({ path }).close();
    await Promise.all(
      Array.from({ length: 4 }, () =>
        promisify(execFile)(
          process.execPath,
          childArgs(
            path,
            `
    try {
      for(let i=0;i<40;i++) await db.transact(async tx=>{
        const current=await tx.get("n");
        await new Promise(resolve=>setImmediate(resolve));
        tx.set("n",int64((current?readInt64(current):0n)+1n));
      },{retryLimit:50});
    } finally{db.close();}
  `,
          ),
        ),
      ),
    );
    const db = open({ path });
    try {
      assert.equal(readInt64(await db.get("n")), 160n);
    } finally {
      db.close();
    }
  },
);

test("a reader reopens the committed snapshot while another handle holds the write lock", async (t) => {
  const path = temporary(t);
  const initial = open({ path, historyVersions: 3 });
  try {
    await initial.set("stock", "original");
  } finally {
    initial.close();
  }
  const writer = new DatabaseSync(path);
  try {
    writer.exec("BEGIN IMMEDIATE; PRAGMA user_version=2");
    const reader = open({ path, historyVersions: 3 });
    try {
      assert.equal(String(await reader.get("stock")), "original");
      assert.throws(
        () => open({ path, historyVersions: 4 }),
        /historyVersions/,
      );
      writer.exec("ROLLBACK");
      await reader.set("stock", "restocked");
      assert.equal(String(await reader.get("stock")), "restocked");
    } finally {
      reader.close();
    }
  } finally {
    writer.close();
  }
});

test("a journal switch retries a busy upgrade after the other writer releases its lock", (t) => {
  const path = temporary(t);
  open({ path }).close();
  const writer = new DatabaseSync(path);
  try {
    writer.exec("PRAGMA journal_mode=DELETE; BEGIN IMMEDIATE");
    // Release a real competing writer at the first busy result. This puts
    // both handles at the same point on every run without a timing race.
    const exec = DatabaseSync.prototype.exec;
    let releases = 0;
    t.mock.method(DatabaseSync.prototype, "exec", function (sql) {
      try {
        return exec.call(this, sql);
      } catch (error) {
        if (error.errcode === 5 && releases === 0) {
          exec.call(writer, "ROLLBACK");
          releases++;
        }
        throw error;
      }
    });
    open({ path }).close();
    assert.equal(releases, 1);
  } finally {
    writer.close();
  }
  const probe = new DatabaseSync(path);
  try {
    assert.equal(
      probe.prepare("PRAGMA journal_mode").get().journal_mode,
      "wal",
    );
  } finally {
    probe.close();
  }
});

test("retention belongs to the file and foreign SQLite files stay intact", async (t) => {
  const path = temporary(t);
  const other = new DatabaseSync(path);
  other.exec(
    "CREATE TABLE personal(name TEXT); INSERT INTO personal VALUES ('Ada')",
  );
  other.close();
  assert.throws(() => open({ path }), /format version/);
  const check = new DatabaseSync(path);
  try {
    assert.equal(check.prepare("SELECT name FROM personal").get().name, "Ada");
    assert.equal(
      check.prepare("SELECT count(*) AS n FROM sqlite_master").get().n,
      1,
    );
  } finally {
    check.close();
  }
  const own = temporary(t);
  open({ path: own, historyVersions: 3 }).close();
  assert.throws(
    () => open({ path: own, historyVersions: 4 }),
    /historyVersions/,
  );
  open({ path: own }).close();
});

test("command line supports text, binary, range bounds and all-or-nothing batches", (t) => {
  const path = temporary(t);
  function cli(args, input, success = true) {
    const run = spawnSync(
      process.execPath,
      ["dist/cli.js", "--db", path, ...args],
      { input, encoding: "utf8" },
    );
    assert.equal(run.status, success ? 0 : 1, run.stderr);
    return success ? run.stdout.trim() : run.stderr;
  }
  cli(
    ["batch"],
    JSON.stringify([
      ["set", "a", "1"],
      ["set", "b", "2"],
      ["set", "c", "3"],
    ]),
  );
  assert.equal(cli(["get", "missing"]), "null");
  assert.equal(
    cli(["--reverse", "--limit", "1", "range", "a", "c"]),
    '{"key":"b","value":"2"}',
  );
  assert.match(
    cli(["batch"], '[["set","a","bad"],["wat"]]', false),
    /Invalid write/,
  );
  assert.equal(cli(["get", "a"]), '"1"');
  cli(["--hex", "set", "00ff", "ff00"]);
  assert.equal(cli(["--hex", "scan", "00"]), '{"key":"00ff","value":"ff00"}');
  assert.match(cli(["--hex", "get", "abc"], undefined, false), /hexadecimal/);
  assert.match(cli(["scan"], undefined, false), /--hex/);
  cli(["add", "total", "7"]);
  cli(["add", "total", "--", "-1"]);
  assert.equal(cli(["--hex", "get", "746f74616c"]), '"0600000000000000"');
  cli(["clear-range", "a", "c"]);
  cli(["clear", "c"]);
  assert.equal(cli(["get", "b"]), "null");
  assert.equal(cli(["get", "c"]), "null");
});
