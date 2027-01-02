# FoundationDB TypeScript - Transactional key-value storage for Node.js

Update related keys in one transaction, scan them in byte order, and watch for changes. Use a private in-memory database, reopen a local file across processes, or connect to a FoundationDB cluster through the same async TypeScript API.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/foundationdb-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/foundationdb-typescript/blob/main/GUIDE.md) · [Transfer example](examples/transfers.mjs) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the project root, build the package and run the example.

```sh
npm ci
npm run build
node examples/transfers.mjs
```

Two requests submit the same payment. [`transactOnce`](GUIDE.md#replay-a-request) records a receipt under the payment ID so both callers get the same result and the balances change once.

```text
Ada 70
Ben 30
pay-42 moved 30 from Ada to Ben
```

[Install from source](#install-from-source) to use this checkout in another project.

## Reserve inventory

Save this as `inventory.mjs` in the project root and run `node inventory.mjs`. The stock update and reservation commit together. A concurrent change to the stock triggers a fresh attempt.

```js
import { open, Subspace, int64, readInt64 } from "foundationdb-typescript";

const db = open();
try {
  const stock = new Subspace(["stock"]);
  const orders = new Subspace(["orders"]);
  const item = stock.pack(["tea"]);
  await db.set(item, int64(5));

  const remaining = await db.transact(async tx => {
    const available = readInt64(await tx.get(item));
    if (available < 2n) throw new Error("Insufficient stock");
    tx.add(item, -2);
    tx.set(orders.pack(["tea", 42]), int64(2));
    return available - 2n;
  });
  console.log(remaining); // 3n
} finally {
  db.close();
}
```

## Resume an ordered feed

Give each partition a dedicated checkpoint key and each record a stable position starting at zero. `applyPage` commits the new position together with the writes. On replay, the callback receives just the unseen suffix. A gap raises `PageGapError` with the expected and received positions.

```ts
import { applyPage, open, pack, Subspace } from "foundationdb-typescript";

const db = open({ path: "stock.sqlite" });
const stock = new Subspace(["stock"]);
const checkpoint = pack(["next", "warehouse-1"]);
try {
  const rows = [{ sku: 1n, qty: 4 }, { sku: 9007199254740993n, qty: 2 }];
  const result = await applyPage(db, { checkpoint, start: 0n, rows }, (tx, suffix) => {
    for (const row of suffix) tx.set(stock.pack([row.sku]), pack([row.qty]));
  });
  console.log(result.next); // 2n
  for (const { key } of await db.getPrefix(stock.prefix)) {
    const [sku] = stock.unpack(key, { integers: "bigint" });
    console.log(sku); // 1n, then 9007199254740993n
  }
} finally {
  db.close();
}
```

Use immutable rows for retries and keep callback effects in the transaction. Acknowledge the source after the promise resolves. The checkpoint stores the next position as a signed 64-bit integer, encoded with `int64`. The result's `applied` count describes the final successful attempt. A replay of a completed page returns zero.

Both `unpack` and `Subspace.unpack` accept `{ integers: "bigint" }` for uniform integer types, including nested tuples. The default `"auto"` mode uses numbers for safe integers and bigints for larger magnitudes.

## Keep data on disk

Use `open({ path: "shop.sqlite" })` in Node.js or open the same file from the command line. These commands write two records atomically and print them in ascending key order.

```sh
echo '[["set","order/2","Paris"],["set","order/1","Oslo"]]' | node dist/cli.js --db shop.sqlite batch
node dist/cli.js --db shop.sqlite scan order/
```

```json
{"key":"order/1","value":"Oslo"}
{"key":"order/2","value":"Paris"}
```

The embedded engine implements multiversion reads, optimistic conflict checking, atomic mutations and watches in TypeScript. Node's built-in SQLite provides local storage and crash recovery. Each file belongs to this package's embedded format.

## Connect to FoundationDB

Install the [FoundationDB C client](https://apple.github.io/foundationdb/downloads.html) for your cluster and the optional Node binding with `npm install foundationdb`. The cluster client loads the binding when you call `openCluster`.

```js
import { openCluster } from "foundationdb-typescript";

const db = openCluster({ clusterFile: "/etc/foundationdb/fdb.cluster" });
try {
  const rows = await db.getPrefix("order/", { limit: 10 });
  for (const { key, value } of rows) console.log(key, value);
} finally {
  db.close();
}
```

The [guide](GUIDE.md) covers deployment choices, binary encodings, directory management, commit versions, retries and watch lifetimes.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `foundationdb-ts`.

After populating `shop.sqlite`, run `node dist/cli.js --db shop.sqlite scan order/ --limit 5` to inspect the first five matching keys as JSON Lines. Add `--reverse` to start at the other end of the range.

Use `size` to count the key and value bytes for these orders. Use `split` to [plan a scan](GUIDE.md#plan-a-scan) in adjacent ranges, each targeting 10 bytes here.

```sh
node dist/cli.js --db shop.sqlite size order/
node dist/cli.js --db shop.sqlite split order/ order0 10
```

```text
23
{"begin":"order/","end":"order/2"}
{"begin":"order/2","end":"order0"}
```

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/transfers.mjs). The transfer leaves Ada with 70 and Ben with 30.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `foundationdb-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `foundationdb-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/foundationdb-ts" --version
```

## Development

Run `npm test` for the local suite, `npm run typecheck` for strict types, and `npm run lint` for formatting. `npm run test:package` installs the archive in a fresh project and checks the declarations, example and CLI. The [cluster suite](GUIDE.md#run-the-cluster-suite) runs separately on a private loopback server.
