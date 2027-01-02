import test from "node:test";
import assert from "node:assert/strict";
import {
  pack,
  unpack,
  tuple,
  packWithVersionstamp,
  Float32,
  Float64,
  Versionstamp,
  UUID,
  Subspace,
  compare,
  int64,
  readInt64,
  strinc,
  keyAfter,
  prefixRange,
} from "foundationdb-typescript";
import * as subpath from "foundationdb-typescript/tuple";

test("matches FoundationDB standard bytes for all tuple type families", () => {
  assert.equal(subpath.pack, tuple.pack);
  const cases = [
    [[], ""],
    [[null], "00"],
    [[Buffer.from("foo\0bar")], "01666f6f00ff62617200"],
    [["FÔO\0bar"], "0246c3944f00ff62617200"],
    [[[Buffer.from("foo\0bar"), null, []]], "0501666f6f00ff6261720000ff050000"],
    [[-5551212], "11ab4b93"],
    [[-256], "12feff"],
    [[-255], "1300"],
    [[-1], "13fe"],
    [[0], "14"],
    [[255], "15ff"],
    [[256], "160100"],
    [[2n ** 64n], "1d09010000000000000000"],
    [[-(2n ** 64n)], "0bf6feffffffffffffffff"],
    [[new Float32(-42)], "203dd7ffff"],
    [[new Float64(1)], "21bff0000000000000"],
    [[-0], "217fffffffffffffff"],
    [[false, true], "2627"],
    [
      [new UUID("01234567-89ab-cdef-0123-456789abcdef")],
      "300123456789abcdef0123456789abcdef",
    ],
    [
      [Versionstamp.complete(Buffer.alloc(10, 2), 3)],
      "33020202020202020202020003",
    ],
  ];
  for (const [items, hex] of cases) {
    assert.equal(pack(items).toString("hex"), hex);
    assert.equal(pack(unpack(Buffer.from(hex, "hex"))).toString("hex"), hex);
  }
});

test("preserves floating-point bits, including signed zero and NaN payloads", () => {
  const values = [
    "20ffc0002a",
    "20001ffffe",
    "217fffffffffffffff",
    "218000000000000000",
    "21fff0000000000001",
    "21000ffffffffffffe",
  ];
  for (const hex of values) {
    const raw = Buffer.from(hex, "hex");
    const [val] = unpack(raw);
    assert.deepEqual(pack([val]), raw);
    assert.equal(raw.toString("hex"), hex);
  }
  assert(Object.is(unpack(pack([-0]))[0].value, -0));
  assert.equal(unpack(pack([1.25]))[0], 1.25);
  assert.equal(unpack(pack([new Float32(0.1)]))[0].value, Math.fround(0.1));
});

test("orders full-width integers across byte boundaries without rounding", () => {
  let last;
  const cases = [0n];
  for (let i = 1n; i <= 255n; i++) {
    const boundary = 1n << (8n * i);
    if (i < 255n) {
      cases.push(boundary, boundary + 1n, -boundary, -boundary - 1n);
    }
    cases.push(boundary - 1n, 1n - boundary);
  }
  cases.sort((a, b) => Number(a > b) - Number(a < b));
  for (const n of cases) {
    const encoded = pack([n]);
    assert.equal(BigInt(unpack(encoded)[0]), n);
    if (last) {
      assert(last.compare(encoded) < 0);
    }
    last = encoded;
  }
  assert.throws(() => pack([1n << 2040n]), /255/);
  assert.throws(() => pack([2 ** 53]), /bigint/);
  assert.throws(() => int64(2 ** 53), /bigint/);
  assert.throws(() => readInt64(Buffer.alloc(7)), /8-byte/);
  assert.equal(readInt64(int64(-(1n << 63n))), -(1n << 63n));
});

test("round trips nulls, Unicode, leading byte order marks and nested tuples", () => {
  const items = [
    null,
    0,
    "",
    "\uFEFFz",
    "a\0🚀é",
    Buffer.of(0, 0, 255),
    [null, [], [null, "hi"]],
    true,
    2n ** 100n,
  ];
  assert.deepEqual(unpack(pack(items)), items);
  assert(compare([[]], [[null]]) < 0);
  assert(compare([["a"]], [["a", null]]) < 0);
  assert(compare(["a"], ["a", "b"]) < 0);
  assert(compare([Buffer.of(255)], [""]) < 0);
  const raw = new UUID("ABCDEF01-2345-6789-abcd-ef0123456789");
  assert.equal(
    unpack(pack([raw]))[0].toString(),
    "abcdef01-2345-6789-abcd-ef0123456789",
  );
});

test("computes versionstamp trailer offsets across raw, escaped and nested prefixes", () => {
  const sub = new Subspace(["a\0b"], Buffer.of(0xff, 0));
  const data = sub.packWithVersionstamp([[null, Versionstamp.incomplete(513)]]);
  const pos = data.readUInt32LE(data.length - 4);
  assert.equal(pos, sub.prefix.length + 4);
  assert.deepEqual(data.subarray(pos, pos + 10), Buffer.alloc(10, 255));
  assert.equal(data.readUInt16BE(pos + 10), 513);
  assert.equal(
    Versionstamp.fromBytes(data.subarray(pos, pos + 12)).isComplete,
    false,
  );
  assert.throws(() => packWithVersionstamp(["none"]), /incomplete/);
  assert.throws(
    () =>
      packWithVersionstamp([
        Versionstamp.incomplete(),
        [Versionstamp.incomplete()],
      ]),
    /exactly one/,
  );
  assert.throws(
    () => pack([Versionstamp.incomplete()]),
    /packWithVersionstamp/,
  );
  assert.throws(() => Versionstamp.complete(Buffer.alloc(10, 255)), /all-ff/);
  assert.throws(() => Versionstamp.incomplete(65536), /userVersion/);
  assert.throws(() => Versionstamp.fromBytes(Buffer.alloc(11)), /12/);
});

test("rejects malformed encodings, unsupported values and excessive nesting", () => {
  for (const hex of [
    "01",
    "0200ff",
    "02ff00",
    "05",
    "0500ff",
    "06",
    "0bff",
    "0b",
    "1d03010203",
    "15",
    "20ff",
    "21",
    "30",
    "33",
    "ff",
  ]) {
    assert.throws(() => unpack(Buffer.from(hex, "hex")), Error, hex);
  }
  for (const item of [undefined, {}, new Date(), Symbol(), () => 1, "\ud800"]) {
    assert.throws(() => pack([item]), TypeError);
  }
  assert.throws(() => new UUID("x"), TypeError);
  assert.throws(() => new Float32(Buffer.alloc(8)), RangeError);
  const circular = [];
  circular.push(circular);
  assert.throws(() => pack(circular), /nesting/);
  assert.throws(() => unpack(Buffer.alloc(130, 5)), /nesting/);
});

test("separates raw prefixes from tuple descendants and protects returned bytes", () => {
  const space = new Subspace(["user"], Buffer.of(2)).subspace([1]);
  const prefix = space.prefix;
  const saved = Buffer.from(prefix);
  prefix.fill(255);
  assert.deepEqual(space.prefix, saved);
  assert.deepEqual(space.unpack(space.pack(["name"])), ["name"]);
  assert(space.contains(saved));
  assert.throws(() => space.unpack(Buffer.of(3)), /outside/);
  const { begin, end } = space.range();
  assert(begin.compare(saved) > 0);
  assert(
    begin.compare(space.pack([null])) === 0 &&
      end.compare(space.pack(["a"])) > 0,
  );
  assert.deepEqual(strinc(Buffer.of(1, 255, 255)), Buffer.of(2));
  assert.throws(() => strinc(Buffer.of(255)), RangeError);
  assert.deepEqual(keyAfter("a"), Buffer.of(97, 0));
  assert.deepEqual(prefixRange(""), {
    begin: Buffer.alloc(0),
    end: Buffer.of(255),
  });
});
