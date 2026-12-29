import test from "node:test";
import { open } from "foundationdb-typescript";
import { contract } from "./contract.mjs";
for (const [name, run] of Object.entries(contract)) {
  test(name, { timeout: 5000 }, async (t) => {
    const db = open();
    t.after(() => db.close());
    await run(db);
  });
}
