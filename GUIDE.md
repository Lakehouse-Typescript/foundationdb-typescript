# Using FoundationDB TypeScript

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Open and close a database](#open-and-close-a-database) · [Transactions and retries](#transactions-and-retries) · [Bytes, ranges and selectors](#bytes-ranges-and-selectors) · [Atomic operations and watches](#atomic-operations-and-watches) · [Tuples and versionstamps](#tuples-and-versionstamps) · [Directories](#directories) · [CLI](#cli) · [Run the cluster suite](#run-the-cluster-suite)

[Transfer example](examples/transfers.mjs)

## Open and close a database

`open()` creates a private in-memory database. `open({ path: "shop.sqlite" })` opens or creates a local file. Create its parent directory first. File handles on the same machine share data and coordinate commits through SQLite WAL with full synchronization. Keep the file and its SQLite sidecars together. Use a local filesystem with SQLite locking support.

Embedded calls perform synchronous storage work inside individual reads and commits. Your application can await other tasks between operations while the transaction retains its logical read version. Use bounded scans to control memory and event-loop latency. For replication, distributed transactions across hosts, cluster administration and cluster backup, use an existing FoundationDB deployment with `openCluster()`.

`openCluster()` uses the native client's default cluster file. Supply `clusterFile` to select a deployment. The default binding API version is 720 and the native timeout is 5,000 ms per attempt. Set `apiVersion` to a version supported by both the installed client and Node binding. All cluster handles in one process share the selected API version. The native client supplies the cluster's version window and network behavior.

Call `db.close()` in a `finally` block. In TypeScript, `using db = open()` performs the same cleanup. Closing cancels outstanding local transactions and watches.

## Transactions and retries

`await db.transact(async tx => { ... })` commits the callback's return value and writes as one successful attempt. A thrown application error discards pending writes. Writes inside the callback are synchronous. Reads return promises. Await all reads and directory operations before the callback returns.

The callback can run multiple times. Keep external effects such as sending mail after the transaction returns. To submit a payment safely across retries, record a stable request ID with the transfer and check its receipt on every attempt. The [transfer example](examples/transfers.mjs) does this for simultaneous requests.

| Option | Default | Behavior |
| --- | --- | --- |
| `retryLimit` | 10 | Additional attempts after the first call |
| `timeoutMs` | 0 | Overall deadline in milliseconds, with zero leaving timing to the backend |
| `signal` | optional | An AbortSignal cancels the pending callback and future attempts |
| `retryUnknownResult` | false | Opt in to repeating a callback when commit status is uncertain |
| `sizeLimit` | 10,000,000 | Commit size in bytes, from 32 through 10,000,000 |

A deadline or abort can stop waiting for the callback. Use the same signal for any asynchronous work the callback starts. Once commit begins, await its outcome. Cluster errors with code 1021 or 1039 mean the write may already be durable. By default the caller receives this error and can check its receipt. Set `retryUnknownResult` for idempotent writes.

Use `await db.transactWithVersion(body)` for `{ result, version, versionstamp }`. The version is a bigint. Read-only commits return `-1n` and an undefined stamp. For manual control, call `db.createTransaction()`, then `await tx.commit()` once or `tx.cancel()`. A fresh attempt uses a new transaction.

### Snapshots and conflicts

The first read pins a version. Subsequent reads see this version plus the transaction's own writes. `tx.snapshot.get(key)` and other snapshot reads share that view and omit the read conflict range. A read-write commit checks ordinary reads against newer write conflict ranges, including keys inserted in a previously empty span. Blind writes and atomic increments can proceed concurrently.

Use `tx.addReadConflictKey(key)`, `tx.addWriteConflictKey(key)` or their `Range(begin, end)` variants to coordinate additional data. `tx.nextWriteNoWriteConflictRange()` suppresses conflict registration for the next mutation. Use it with an explicit coordination strategy. Inspect `await tx.getReadConflictRanges()` and `await tx.getWriteConflictRanges()` to see the disjoint ranges. The cluster implementation uses the native transaction's special key space for these diagnostics.

Read or save a version with `await tx.getReadVersion()`. Call `tx.setReadVersion(version)` before a new transaction's first read to revisit it. A local file retains 10,000 prior commits by default. Set `historyVersions` when creating the file to choose the window. Reopen with the same value or omit it. Expired reads raise `FDBError` code 1007. When pinning an explicit version, use a manual transaction or `retryLimit: 0` to handle expiry directly.

User keys are at most 10,000 bytes and sort below the single byte `ff`. Values hold up to 100,000 bytes. `await tx.getApproximateSize()` estimates mutation and conflict bytes as the transaction grows. Embedded commits account for the final mutation set and merged conflict ranges. The native client checks the cluster request size.

## Bytes, ranges and selectors

The API accepts UTF-8 strings, Buffer and Uint8Array. Reads return owned Buffer values. A missing key returns `undefined`, and an empty value returns a zero-length Buffer. Use `int64(n)` and `readInt64(value)` for signed little-endian counters. `tx.add(key, amount)` accepts a safe integer, bigint or raw operand bytes.

Ranges include `begin` and exclude `end`. `getRange()` covers all user keys. `getPrefix(p)` and `clearPrefix(p)` include the exact prefix key. The empty prefix addresses the entire user keyspace. `limit: 0` reads the entire requested range. `reverse: true` starts at the upper end. Each result has `key` and `value` fields.

The embedded engine orders pending keys on the first range read in a transaction. Subsequent scan pages seek into that order and resolve the current value for each key. Adding or removing pending keys refreshes the order on the next range read.

```js
import { open, KeySelector } from "foundationdb-typescript";

const db = open();
try {
  await db.transact(tx => {
    for (const key of ["row/a", "row/b", "row/c"]) tx.set(key, key);
  });
  const after = KeySelector.firstGreaterThan("row/a");
  for await (const { key } of db.scan(after, "row0", { batchSize: 1 })) {
    console.log(key.toString()); // row/b, then row/c
  }
} finally {
  db.close();
}
```

`KeySelector` provides `lastLessThan`, `lastLessOrEqual`, `firstGreaterOrEqual` and `firstGreaterThan`. Apply `.add(offset)` to skip keys. `getKey` returns the empty key below the first row and the byte `ff` above the final row. A scan uses a single transaction for all batches. For long exports, resume in a new transaction using `firstGreaterThan(lastKey)` and expect each transaction to see its own snapshot.

## Atomic operations and watches

`tx.atomic(name, key, operand)` applies an operation against the commit-time value. The operations `add`, `min`, `max`, `bitAnd`, `bitOr` and `bitXor` use the operand's byte width. Numeric min and max compare unsigned little-endian values. `byteMin` and `byteMax` use lexicographic byte order. `appendIfFits` keeps the current value if the combined result exceeds the value limit. `compareAndClear` removes the key on equality.

```js
import { open } from "foundationdb-typescript";

const db = open();
try {
  await db.set("status", "queued");
  const { value, watch } = await db.getAndWatch("status");
  console.log(value.toString()); // queued
  await db.set("status", "sent");
  await watch.promise;
  console.log((await db.get("status")).toString()); // sent
} finally {
  db.close();
}
```

A watch signals a change. Read again for the latest value and register a fresh watch to keep observing. Return the watch object from a transaction and await its promise after commit. `watch.cancel()` releases it and rejects the promise with code 1101. Local watches check same-handle commits directly and poll other handles every 25 ms by default. Configure `watchPollMs` to adjust this interval. If another writer advances beyond retained history, register again after code 1007.

## Tuples and versionstamps

`pack` and `unpack` implement FoundationDB tuple bytes. Import them from the package root or `foundationdb-typescript/tuple`. Supported elements include null, byte strings, Unicode, nested arrays, booleans, integers up to 255 bytes, Float32, Float64, UUID and Versionstamp. Safe integral numbers encode as integers. Use bigint for larger integers. Decoding returns a number when the integer fits safely, otherwise a bigint. Fractional numbers use binary64. Explicit Float32 and Float64 wrappers accept either a number or big-endian IEEE bytes. A decoded Float32, integral double, signed zero or NaN retains its representation in a wrapper with a `.value` getter. Nesting supports 128 levels.

`new Subspace(["users"], rawPrefix)` combines an optional binary prefix with a tuple. Use `space.pack([id])`, `space.unpack(key)` or `space.subspace([child])`. `space.range([id])` returns `{ begin, end }` for the tuple's proper descendants. To include its exact key, use `db.getPrefix(space.pack([id]))`.

Use `space.packWithVersionstamp([Versionstamp.incomplete(1)])` and `tx.setVersionstampedKey(encoded, value)` for commit-ordered records. Use `tx.setVersionstampedValue(key, packWithVersionstamp([...]))` for values. Each operand carries exactly one incomplete stamp and a four-byte little-endian offset. The cluster or embedded engine fills ten transaction bytes at commit. The final two bytes carry the user version, from 0 to 65535, for ordering multiple entries within a commit.

## Directories

`directory.createOrOpen(db, ["shop", "orders"], { layer: "v1" })` returns a tuple subspace. A string denotes a single name, and an array describes a path. Use `directory.open`, `create`, `exists`, `list`, `move`, `remove` and `removeIfExists` with a database or a transaction. Pass the transaction when changing records and the directory tree together.

The default metadata prefix is `fe`. The allocator uses integer tuple prefixes for data. Dedicate these namespaces to the directory layer or choose a separate `new DirectoryLayer({ nodePrefix, contentPrefix })`. To supply a custom prefix at creation, set `allowManualPrefixes: true` on the layer. The prefix check covers ancestors, descendants and metadata.

A move updates parent links while preserving data prefixes. Removal clears the subtree and its contents. Reopen handles by path after a move or removal. A directory with `layer: "partition"` contains an independent directory tree. Store records in its children and keep moves within one partition.

## CLI

After installation use `foundationdb-ts` or `foundationdb-typescript`. Choose `--db FILE` for a local file or `--cluster FILE` for a cluster file. Run `--help` for all commands. Text input uses UTF-8. `--hex` accepts and prints exact bytes. The integer for `add` always uses decimal notation.

```sh
foundationdb-ts --db shop.sqlite --hex set 0100 ff00
foundationdb-ts --db shop.sqlite --hex get 0100
foundationdb-ts --db shop.sqlite --reverse --limit 5 scan order/
foundationdb-ts --db shop.sqlite add counter -- -1
```

`batch` reads a JSON array of string arrays from standard input. Each entry is a `set`, `clear`, `clear-range` or `add` command. Validation applies to the entire transaction.

## Run the cluster suite

Use matching FoundationDB server, CLI, C library and Python binding installations. The reference run uses FoundationDB 7.4.8 with binding API 720. Install the optional Node peer with `npm install --no-save foundationdb`, then run `npm run test:cluster`. Set `FDBSERVER`, `FDBCLI` and `PYTHON` to absolute executable paths for custom installations.

The script creates its own loopback server, cluster file and temporary directories. It runs the shared behavior tests, compares seeded mutations and selector conflict boundaries, and verifies tuples and directory operations with Python. It shuts down the temporary server and removes its files afterward.
