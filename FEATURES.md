# Features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Transfer example](examples/transfers.mjs)

## Choose a backend

| Capability | Embedded | Cluster |
| --- | --- | --- |
| Open | `open()` or `open({ path })` | `openCluster({ clusterFile })` |
| Storage | Private memory or a local SQLite file | Existing FoundationDB deployment |
| Transaction coordination | TypeScript version and conflict tracking, serialized file commits | FoundationDB client and cluster |
| Historical reads | Configurable retained commit count | Cluster version window |
| Scan planning | Exact live key and value bytes | Native size estimates and split points |
| Watches | Commit checks and cross-process polling | Native FoundationDB watches |
| Setup | Node.js 22.15+ | Node.js, FoundationDB C client and optional `foundationdb` package |

## Shared API

| Task | Operations |
| --- | --- |
| Read and write bytes | `get`, `set`, `clear`, `clearRange`, `clearPrefix` |
| Scan in key order | `getKey`, `getRange`, `getPrefix`, `scan`, limits, reverse order and selector offsets |
| [Plan a scan](GUIDE.md#plan-a-scan) | `getEstimatedRangeSizeBytes` and `getRangeSplitPoints` on a database, transaction or snapshot |
| Compose transactions | `transact`, `transactWithVersion`, `createTransaction`, `commit`, `cancel`, snapshot reads |
| [Control retries](GUIDE.md#commit-outcomes) | Retry limit, timeout, abort signal and per-attempt `commitOutcome` |
| [Replay a request](GUIDE.md#replay-a-request) | `transactOnce` stores a result with the writes and returns it on replay |
| Inspect a transaction | Read version, committed version, versionstamp, approximate size and read/write conflict ranges |
| Control conflicts | Explicit read and write conflict keys or ranges, per-mutation write conflict suppression and opt-in conflict reports |
| Mutate atomically | Little-endian addition, bitwise AND/OR/XOR, numeric and byte min/max, conditional append and compare-and-clear |
| Order events | Versionstamped keys and values, nested stamps and user versions |
| Observe changes | `watch`, `getAndWatch`, `setAndWatch`, `clearAndWatch`, watch cancellation and database cleanup |
| Encode keys | Tuple packing, nested tuples, arbitrary integers, floating-point values, UUIDs, versionstamps and subspaces |
| Organize records | Absolute and relative directory paths, layers, child listing, prefix allocation, moves, recursive removal and partitions |
| Operate from a shell | Both CLI names, UTF-8 or hex, JSON Lines scans, range planning and atomic JSON batches |

## Compatibility checks

The local tests cover transactions, malformed encodings, file recovery, simultaneous writers, randomized model comparisons and command-line behavior. The optional integration suite runs the same public operations against a temporary FoundationDB server, compares mutation results and exact conflict ranges, and exchanges directory data with the Python binding.

The reference points are the [FoundationDB developer guide](https://apple.github.io/foundationdb/developer-guide.html), [tuple specification](https://github.com/apple/foundationdb/blob/7.4.8/design/tuple.md), [directory implementation](https://github.com/apple/foundationdb/blob/7.4.8/bindings/python/fdb/directory_impl.py) and [atomic operations](https://github.com/apple/foundationdb/blob/7.4.8/fdbclient/include/fdbclient/Atomic.h).
