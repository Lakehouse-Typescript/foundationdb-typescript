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
| `retryUnknownResult` | false | Allow retries for retryable errors with an unknown commit outcome |
| `reportConflictingKeys` | false | Include affected read ranges when a commit reports a conflict |
| `sizeLimit` | 10,000,000 | Commit size in bytes, from 32 through 10,000,000 |

A deadline or abort can stop waiting for the callback. Use the same signal for any asynchronous work the callback starts. Once commit begins, await its outcome.

Use `await db.transactWithVersion(body)` for `{ result, version, versionstamp }`. The version is a bigint. Read-only commits return `-1n` and an undefined stamp. For manual control, call `db.createTransaction()`, then `await tx.commit()` once or `tx.cancel()`. A fresh attempt uses a new transaction.

### Commit outcomes

When a transaction raises an `FDBError` or `CommitMetadataError`, check `error.commitOutcome`. It describes the attempt that raised the error. A previous attempt with an unknown outcome may already have written its data.

| Outcome | Meaning | Next step |
| --- | --- | --- |
| `"not_committed"` | This attempt ended before submission or the database rejected it. | Follow the retry policy for the error code. |
| `"unknown"` | The writes may already be durable. | Reconcile using the same operation ID and receipt. |
| `"committed"` | The cluster confirmed the commit. Reading the version or versionstamp then raised a `CommitMetadataError`. | Treat the writes as complete. Inspect `error.cause` for details. |

`FDBError.maybeCommitted` is true for `"unknown"`. This includes codes 1021 and 1039, plus timeouts (1031) and cancellations (1025 or 1101) reported during native commit. A timeout before submission has outcome `"not_committed"`.

By default, unknown results go directly to the caller. For idempotent callbacks, `retryUnknownResult: true` allows retries of codes 1021 and 1039 within the retry budget. Timeouts and cancellations always return control to the caller.

### Replay a request

Give each operation a dedicated receipt key. `transactOnce(db, receipt, body, options)` reads this key on each attempt and commits the callback's result alongside its writes. After a lost acknowledgement, repeat the call with the same key and inputs. Concurrent attempts race on the receipt, so only one set of changes commits.

```js
import { open, pack, readInt64, transactOnce } from "foundationdb-typescript";

const db = open();
try {
  const receipt = pack(["receipts", "purchase-42"]);
  const purchase = () => transactOnce(db, receipt, tx => {
    tx.add("sold", 2);
    return "reserved";
  });
  const first = await purchase();
  const again = await purchase();
  console.log(first.result.toString(), again.replayed); // reserved true
  console.log(readInt64(await db.get("sold"))); // 2n
} finally {
  db.close();
}
```

The callback can run again on a conflict. Keep its effects inside the transaction. Return a string or byte array of up to 100,000 encoded bytes, or return void for an empty receipt. The returned `result` is a Buffer. `replayed` is true when the final attempt found a receipt.

Reserve the key for this helper and retain it for as long as requests can recur. Clearing it lets the next request apply again. The [transfer example](examples/transfers.mjs) compares the recorded details with the input to detect an ID reused for a different payment.

### Snapshots and conflicts

The first read pins a version. Subsequent reads see this version plus the transaction's own writes. `tx.snapshot.get(key)` and other snapshot reads share that view and omit the read conflict range. A read-write commit checks ordinary reads against newer write conflict ranges, including keys inserted in a previously empty span. Blind writes and atomic increments can proceed concurrently.

Use `tx.addReadConflictKey(key)`, `tx.addWriteConflictKey(key)` or their `Range(begin, end)` variants to coordinate additional data. `tx.nextWriteNoWriteConflictRange()` suppresses conflict registration for the next mutation. Use it with an explicit coordination strategy. Inspect `await tx.getReadConflictRanges()` and `await tx.getWriteConflictRanges()` to see the disjoint ranges. The cluster implementation uses the native transaction's special key space for these diagnostics.

To investigate contention, use `db.createTransaction({ reportConflictingKeys: true })` or pass `{ reportConflictingKeys: true, retryLimit: 0 }` to `db.transact`. On error 1020, `error.conflictingRanges` contains the read intervals that overlapped concurrent writes when the backend provides diagnostics. A single changed key can flag a whole interval. With retries enabled, the caller sees the final attempt's error.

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

### Plan a scan

Use the committed byte count to scope an export. Split points give ordered boundaries for adjacent half-open ranges. Each key belongs to exactly one range, including keys equal to an interior split point.

```js
import { open, prefixRange } from "foundationdb-typescript";

const db = open();
try {
  await db.set("order/1", "Oslo");
  await db.set("order/2", "Paris");
  const { begin, end } = prefixRange("order/");
  console.log(await db.getEstimatedRangeSizeBytes(begin, end)); // 23
  const points = await db.getRangeSplitPoints(begin, end, 10);
  for (let i = 1; i < points.length; i++) {
    for await (const { key } of db.scan(points[i - 1], points[i])) {
      console.log(key.toString()); // order/1, then order/2
    }
  }
} finally {
  db.close();
}
```

The embedded engine counts live key and value bytes exactly. The cluster supplies estimates. Choose a positive integer byte target and allow room for large records and variation in the estimates. The first and last boundaries are the requested endpoints. Equal endpoints produce one boundary and zero ranges.

Both helpers also work on `tx` and `tx.snapshot`. They describe current committed storage independently of the transaction's read version and pending writes, and leave the read conflict set unchanged. Each `db.scan` opens a fresh transaction. To share a read version across ranges, use `tx.snapshot.scan` inside one transaction.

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

A watch signals a change. Read again for the latest value and register a fresh watch to keep observing. Use `const watch = await db.setAndWatch("status", "queued")` to write the initial value and register the watch atomically. Use `await db.clearAndWatch("status")` to start with an absent key.

Return the watch object from a transaction and await its promise after commit. A pending watch receives the commit error if its attempt fails. `tx.cancel()` cancels the transaction and its pending watches with code 1025. `watch.cancel()` releases just that watch with code 1101. A manual transaction also releases its watches on timeout or abort.

Local watches check same-handle writes directly and poll other handles every 25 ms by default. Configure `watchPollMs` to adjust this interval. If another writer advances beyond retained history, register again after code 1007.

## Tuples and versionstamps

`pack` and `unpack` implement FoundationDB tuple bytes. Import them from the package root or `foundationdb-typescript/tuple`. Supported elements include null, byte strings, Unicode, nested arrays, booleans, integers up to 255 bytes, Float32, Float64, UUID and Versionstamp. Safe integral numbers encode as integers. Use bigint for larger integers. Decoding returns a number when the integer fits safely, otherwise a bigint. Fractional numbers use binary64. Explicit Float32 and Float64 wrappers accept either a number or big-endian IEEE bytes. A decoded Float32, integral double, signed zero or NaN retains its representation in a wrapper with a `.value` getter. Nesting supports 128 levels.

`new Subspace(["users"], rawPrefix)` combines an optional binary prefix with a tuple. Use `space.pack([id])`, `space.unpack(key)` or `space.subspace([child])`. `space.range([id])` returns `{ begin, end }` for the tuple's proper descendants. To include its exact key, use `db.getPrefix(space.pack([id]))`.

Use `space.packWithVersionstamp([Versionstamp.incomplete(1)])` and `tx.setVersionstampedKey(encoded, value)` for commit-ordered records. Use `tx.setVersionstampedValue(key, packWithVersionstamp([...]))` for values. Each operand carries exactly one incomplete stamp and a four-byte little-endian offset. The cluster or embedded engine fills ten transaction bytes at commit. The final two bytes carry the user version, from 0 to 65535, for ordering multiple entries within a commit.

Read stamped data after commit. A read that crosses an unresolved stamp raises code 1036 and the attempt's commit returns the same error. Start a fresh attempt in that case. To replace a pending stamped value and read its replacement within one attempt, call `tx.clear(key)` before `tx.set(key, value)` and then read the key.

## Directories

`directory.createOrOpen(db, ["shop", "orders"], { layer: "v1" })` returns a tuple subspace. A string denotes a single name, and an array describes a path. Use `directory.open`, `create`, `exists`, `list`, `move`, `remove` and `removeIfExists` with a database or a transaction. Pass the transaction when changing records and the directory tree together.

The default metadata prefix is `fe`. The allocator uses integer tuple prefixes for data. Dedicate these namespaces to the directory layer or choose a separate `new DirectoryLayer({ nodePrefix, contentPrefix })`. To supply a custom prefix at creation, set `allowManualPrefixes: true` on the layer. The prefix check covers ancestors, descendants and metadata.

A move updates parent links while preserving data prefixes. Removal clears the subtree and its contents. Reopen handles by path after a move or removal. A directory with `layer: "partition"` contains an independent directory tree. Store records in its children and keep moves within one partition.

Directory handles resolve child paths relative to their own location. For example, `const shop = await directory.createOrOpen(db, "shop")` lets you call `await shop.create(db, "orders")`, `await shop.move(db, "orders", "archive")` and `await shop.list(db)`. Use `shop.moveTo(db, ["stores", "main"])` to move the handle's directory to an absolute path under an existing parent. With the path omitted, `exists`, `remove` and `removeIfExists` act on the handle's own directory.

## CLI

After installation use `foundationdb-ts` or `foundationdb-typescript`. Choose `--db FILE` for a local file or `--cluster FILE` for a cluster file. Run `--help` for all commands. Text input uses UTF-8. `--hex` accepts and prints exact bytes. The integer for `add` always uses decimal notation.

```sh
foundationdb-ts --db shop.sqlite --hex set 0100 ff00
foundationdb-ts --db shop.sqlite --hex get 0100
foundationdb-ts --db shop.sqlite --reverse --limit 5 scan order/
foundationdb-ts --db shop.sqlite size order/
foundationdb-ts --db shop.sqlite split order/ order0 1000000
foundationdb-ts --db shop.sqlite add counter -- -1
```

`size [PREFIX]` prints a byte estimate for matching keys and values. Omit the prefix to cover all user keys. `split BEGIN END BYTES` prints one JSON object with `begin` and `end` per range. Pass each pair to `range` to read that section. Use `--hex` for binary boundaries. Enter the byte target and `--limit` in decimal digits.

`batch` reads a JSON array of string arrays from standard input. Each entry is a `set`, `clear`, `clear-range` or `add` command. Validation applies to the entire transaction.

## Run the cluster suite

Use matching FoundationDB server, CLI, C library and Python binding installations. The reference run uses FoundationDB 7.4.8 with binding API 720. Install the optional Node peer with `npm install --no-save foundationdb`, then run `npm run test:cluster`. Set `FDBSERVER`, `FDBCLI` and `PYTHON` to absolute executable paths for custom installations.

The script creates its own loopback server, cluster file and temporary directories. It runs the shared behavior tests, compares seeded mutations and selector conflict boundaries, and verifies tuples and directory operations with Python. It shuts down the temporary server and removes its files afterward.

The suite checks 2,000 selector cases with pending writes by default. Run `FDB_SELECTOR_CASES=48000 npm run test:cluster` for a longer local comparison.
