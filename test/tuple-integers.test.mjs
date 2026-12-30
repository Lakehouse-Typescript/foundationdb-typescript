import assert from "node:assert/strict";
import { test } from "node:test";
import {
  Subspace,
  Float32,
  Float64,
  pack,
  unpack,
} from "foundationdb-typescript/tuple";

test("tuple integer mode covers all integer widths, signed boundaries and nesting", () => {
  const space = new Subspace(["inventory"]);
  const values = [
    0n,
    1n,
    -1n,
    (1n << 53n) - 1n,
    1n << 53n,
    -(1n << 63n),
    (1n << 63n) - 1n,
  ];
  for (let size = 1n; size <= 255n; size++) {
    const edge = 1n << (size * 8n);
    values.push(edge - 1n, 1n - edge);
    if (size < 255n) {
      values.push(edge, -edge, edge + 17n, -edge - 17n);
    }
  }
  const opts = { integers: "bigint" };
  for (const n of values) {
    const row = ["東京\x00é", n, [n, null, true, 0n]];
    const binary = space.pack(row);
    const view = Buffer.concat([Buffer.of(35), binary]).subarray(1);
    assert.deepEqual(space.unpack(view, opts), row);
    const decoded = unpack(pack([n]));
    assert.equal(
      typeof decoded[0],
      Number.isSafeInteger(Number(n)) ? "number" : "bigint",
    );
    assert.equal(BigInt(decoded[0]), n);
  }
});
test("float encodings, byte strings and empty tuples keep their representations", () => {
  const bytes = pack([
    new Float32(1),
    new Float64(2),
    1.5,
    -0,
    3,
    Buffer.of(255, 0),
  ]);
  const got = unpack(bytes, { integers: "bigint" });
  assert.ok(got[0] instanceof Float32);
  assert.ok(got[1] instanceof Float64);
  assert.equal(got[2], 1.5);
  assert.ok(Object.is(got[3].value, -0));
  assert.equal(got[4], 3n);
  assert.deepEqual(pack(got), bytes);
  assert.deepEqual(unpack(Buffer.alloc(0), { integers: "bigint" }), []);
  assert.deepEqual([pack([3]), pack([2])].map(unpack), [[3], [2]]);
  assert.throws(() => unpack(bytes, { integers: "number" }), TypeError);
});
test("truncated integer payloads fail at every width", () => {
  for (const width of [1n, 6n, 7n, 8n, 9n, 255n]) {
    for (const sign of [-1n, 1n]) {
      const bytes = pack([sign * ((1n << (8n * width)) - 1n)]);
      assert.throws(
        () => unpack(bytes.subarray(0, -1), { integers: "bigint" }),
        /Truncated tuple/,
      );
    }
  }
});

test("decoding preserves input bytes and returns independent binary fields", () => {
  for (const bytes of [Buffer.of(1, 2, 3), Buffer.of(0, 1, 0, 2, 0)]) {
    const packed = pack([bytes, new Float32(-1.5), new Float64(-7), -1234n]);
    const before = Buffer.from(packed);
    const [decoded] = unpack(packed, { integers: "bigint" });
    assert.deepEqual(packed, before);
    decoded.fill(33);
    assert.deepEqual(packed, before);
    const [second] = unpack(packed);
    packed.fill(0);
    assert.deepEqual(second, bytes);
  }
});
