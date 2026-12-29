// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The models that answer from a version's stored tables compile from the
// version's contract (docs/inputs.md, §8): what an upstream table holds by
// then changes neither them nor which tables they answer from. A bind compiles
// from it too, and leaves the version held to it.
import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import type { ContractServer } from "../../test_helpers/contract_server";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withModel } from "../package/load_package";

const FILES = {
   "m.malloy": `source: live is warehouse.table('t') extend {
   dimension: doubled is v * 2
   measure: n is count()
}
source: also_live is warehouse.sql("SELECT k, v FROM t") extend {
   dimension: tripled is v * 3
}
source: people is warehouse.table('customers') extend {
   measure: n is count()
}
#(materialize)
source: stored is warehouse.table('orders') -> { aggregate: total is amount.sum() }`,
};
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const KEY = ["pkg", "1.0.0"] as const;
const REFUSED = { refused: { name: "SourceRefusedError" } };

let stand: HeldServer;
let server: ContractServer;
let jobs: number;
beforeEach(async () => {
   jobs = 0;
   stand = await heldServer((makeSaves) => (request) => {
      jobs++;
      return makeSaves(request);
   });
   ({ server } = stand);
   await server.warehouse.runSQL("CREATE TABLE t AS SELECT 1 AS k, 2 AS v");
   await server.publish(FILES);
   expect(await server.build()).toMatchObject({ failures: [] });
});
afterEach(() => stand.close());

const ask = async (query: string) =>
   withModel(await server.loaded(), "m.malloy", (model) =>
      answerTo(model!, `run: ${query}`),
   );
/** As a start does: what is held of the version comes from the store alone. */
const startAgain = () => {
   stand.held.release(NAME);
   unloadVersion(server.environment, ...KEY);
};
const check = () => server.environment.checkVersionInputs(...KEY);

describe("a version whose compiled models are gone", () => {
   it.each([
      ["dropped", "ALTER TABLE t DROP COLUMN v"],
      ["retyped", "ALTER TABLE t ALTER v TYPE VARCHAR"],
      ["gone with its table", "DROP TABLE t"],
   ])("answers from its table with a column %s", async (_, change) => {
      await server.warehouse.runSQL(change);
      // Another sum, so that only the stored table answers 60.
      await server.warehouse.runSQL("UPDATE orders SET amount = 0");
      server.forgetSchemas();
      startAgain();
      fs.rmSync(stand.directory, { recursive: true, force: true });
      jobs = 0;
      expect(await ask("stored -> { select: total }")).toMatchObject({
         rows: ['{"total":60}'],
         servedFrom: "database",
      });
      expect(jobs).toBeGreaterThan(0);
   });
});

describe("a version that is bound again", () => {
   it.each([
      ["with the contract that its publish captured", () => {}],
      ["once it was loaded from its contract", startAgain],
   ])("is still held to it, %s", async (_, before) => {
      before();
      expect((await server.loaded()).refusedInputCount()).toBe(0);
      await server.warehouse.runSQL("ALTER TABLE t DROP COLUMN v");
      server.forgetSchemas();
      expect(await stand.held.rebind(NAME)).toBeUndefined();
      await check();
      const pkg = await server.loaded();
      expect(await ask("live -> { aggregate: n }")).toMatchObject(REFUSED);
      expect(await ask("people -> { aggregate: n }")).toMatchObject({
         rows: ['{"n":2}'],
      });
      const row = pkg.inputsAnswer().inputs?.find((i) => i.handle === "t");
      expect(row?.findings?.map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
   });
});
