// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A published version's served copy compiles from the version's contract
// (docs/inputs.md, §8), on the load worker and on this thread: what an
// upstream table holds by then changes neither the copy nor which tables it
// answers from.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import * as path from "path";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import type { Binding } from "../materialization/domain/binding";
import { unrecordedAudit } from "../governance/access_record";
import { PackageLoadPool } from "../package/load/package_load_pool";
import type { Model } from "../package/model";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import type { VersionContract } from "./contract";

usePackageLoadPool();

const MODEL = `source: live is lake.table('t') extend {
   dimension: doubled is v * 2
}
source: also_live is lake.sql("SELECT k, v FROM t") extend {
   dimension: tripled is v * 3
}
source: stored is lake.sql("SELECT 0 AS total")
`;
const BINDING: Binding = {
   kind: "persist",
   tier: "database",
   sourceName: "stored",
   connectionName: "lake",
   virtualHandle: "h",
   tablePath: "stored_table",
   schema: [{ name: "total", type: "BIGINT" }],
};

const temp = writeTempPackage({ "m.malloy": MODEL }, { name: "shop" });
let lake: DuckDBConnection;
const opened: DuckDBConnection[] = [];
let config: MalloyConfig;
let contract: VersionContract;
const loaded: Package[] = [];

/** Connect again, as a restart does: a connection caches the schemas it read. */
function connect(): void {
   lake = new DuckDBConnection("lake", path.join(temp.dir, "lake.duckdb"));
   opened.push(lake);
   const own = lake;
   config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["lake", own]]), "lake"),
   );
}

async function load(): Promise<Model> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: config,
      versionId: "1.0.0",
      ...(contract ? { inputs: { contract, refuseFailedModels: true } } : {}),
   });
   loaded.push(pkg);
   contract ??= pkg.getInputContract()!;
   return pkg.getModel("m.malloy")!;
}

async function total(model: Model): Promise<number> {
   const res = await model.runQuery(unrecordedAudit(), {
      query: "run: stored -> { aggregate: t is total.sum() }",
      filterParams: {},
   });
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

beforeAll(async () => {
   connect();
   await lake.runSQL("CREATE TABLE t AS SELECT 1 AS k, 2 AS v");
   await lake.runSQL("CREATE TABLE stored_table AS SELECT 60 AS total");
   await load();
});

afterEach(async () => {
   await lake.runSQL("CREATE OR REPLACE TABLE t AS SELECT 1 AS k, 2 AS v");
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   for (const c of opened) await c.close();
   temp.cleanup();
});

describe.each([["on the load worker"], ["on this thread"]])(
   "a version's served copy compiled %s",
   (where) => {
      const inline = where === "on this thread";

      it.each([
         ["dropped", "ALTER TABLE t DROP COLUMN v"],
         ["retyped", "ALTER TABLE t ALTER v TYPE VARCHAR"],
         ["gone with its table", "DROP TABLE t"],
      ])("answers from its table with a column %s", async (_, change) => {
         await lake.runSQL(change);
         connect();
         const model = await load();
         const offThread = spyOn(
            PackageLoadPool.prototype,
            "compileServedCopy",
         );
         if (inline) offThread.mockImplementation(() => undefined);
         try {
            model.setServedCopyContext(temp.dir, config, {});
            model.setServeBindings([BINDING]);
            await model.prepareServedCopy();
            expect(offThread.mock.calls.length).toBeGreaterThan(0);
            expect(
               offThread.mock.results.some((r) => r.value !== undefined),
            ).toBe(!inline);
            expect(model.servedCopyProblems()).toEqual([]);
            expect(await total(model)).toBe(60);
         } finally {
            offThread.mockRestore();
         }
      });
   },
);
