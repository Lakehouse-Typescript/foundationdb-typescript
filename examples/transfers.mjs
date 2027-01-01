// Run `npm run demo` from the repository root.

import assert from "node:assert/strict";
import {
  open,
  directory,
  int64,
  readInt64,
  Versionstamp,
  pack,
  unpack,
} from "foundationdb-typescript";

const db = open();
try {
  const [accounts, receipts, history] = await db.transact(async (tx) => {
    const accounts = await directory.createOrOpen(tx, ["bank", "accounts"]);
    const receipts = await directory.createOrOpen(tx, ["bank", "receipts"]);
    const history = await directory.createOrOpen(tx, ["bank", "history"]);
    tx.set(accounts.pack(["Ada"]), int64(100));
    tx.set(accounts.pack(["Ben"]), int64(0));
    return [accounts, receipts, history];
  });

  async function transfer(id, from, to, amount) {
    if (amount <= 0n || from === to)
      throw new RangeError("Expected a positive transfer between two accounts");
    return db.transact(async (tx) => {
      const receipt = receipts.pack([id]);
      const details = pack([from, to, amount]);
      const existing = await tx.get(receipt);
      if (existing) {
        if (!existing.equals(details))
          throw new Error("Transfer ID already used with different details");
        return false;
      }
      const debit = accounts.pack([from]);
      const credit = accounts.pack([to]);
      const [balance, recipient] = await Promise.all([
        tx.get(debit),
        tx.get(credit),
      ]);
      if (!balance || !recipient)
        throw new Error("Expected two registered accounts");
      if (readInt64(balance) < amount) throw new Error("Insufficient funds");
      tx.add(debit, -amount);
      tx.add(credit, amount);
      tx.set(receipt, details);
      tx.setVersionstampedKey(
        history.packWithVersionstamp([Versionstamp.incomplete(), id]),
        details,
      );
      return true;
    });
  }

  const attempts = await Promise.all([
    transfer("pay-42", "Ada", "Ben", 30n),
    transfer("pay-42", "Ada", "Ben", 30n),
  ]);
  assert.equal(attempts.filter(Boolean).length, 1);
  const balances = await db.getPrefix(accounts.prefix);
  assert.deepEqual(
    balances.map((row) => readInt64(row.value)),
    [70n, 30n],
  );
  for (const { key, value } of balances)
    console.log(accounts.unpack(key)[0], readInt64(value).toString());

  const events = await db.getPrefix(history.prefix);
  assert.equal(events.length, 1);
  const [{ key, value }] = events;
  const [stamp, id] = history.unpack(key);
  assert(stamp.isComplete);
  const [from, to, amount] = unpack(value);
  console.log(`${id} moved ${amount} from ${from} to ${to}`);
} finally {
  db.close();
}
