"""Cross-language checks on the isolated cluster created by cluster.mjs."""

import json
import sys
import uuid

import fdb
import fdb.tuple

fdb.api_version(720)
db = fdb.open(sys.argv[1])
db.options.set_transaction_timeout(5000)
users = fdb.directory.open(db, ("shop", "users"), layer=b"people")
assert db[users.pack(("Ada", 42))] == b"Oslo"
partition = fdb.directory.open(db, ("org", "accounts"))
assert db[partition.pack((42,))] == b"active"
fdb.directory.move(db, ("shop", "users"), ("shop", "buyers"))
logs = fdb.directory.create_or_open(db, ("org", "logs"))
db[logs.pack((1,))] = b"done"

vectors = []
for i in range(-128, 129):
    items = (i, -(2 ** abs(i)), (None, bytes([i % 256, 0, 255])), "a\0世界", i % 2 == 0)
    vectors.append(fdb.tuple.pack(items).hex())
special = (
    fdb.tuple.SingleFloat(-42),
    1.0,
    -0.0,
    uuid.UUID("abcdefff-0000-4123-9876-000000000001"),
    fdb.tuple.Versionstamp(b"\x03" * 10, 42),
)
vectors.append(fdb.tuple.pack(special).hex())
vectors.append(
    fdb.tuple.pack_with_versionstamp(
        ("α", (None, fdb.tuple.Versionstamp.incomplete(65000))), prefix=b"\x00b"
    ).hex()
)
print(json.dumps(vectors))
