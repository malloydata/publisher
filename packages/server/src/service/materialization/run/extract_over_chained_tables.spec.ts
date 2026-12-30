// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over a stored definition that is itself built on another
 * (docs/extracts.md, "An extract over a stored source"): it is built from the
 * table its own query reads, and not held to the tables that one was built
 * from. A run through the service, into a DuckLake on local files.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as path from "path";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { DUCKLAKE } from "../../connections/types/ducklake";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";

const ENV = "e1";
const PKG = parsePackageName("pa");
const MODEL = `##! experimental { persistence }
source: raw is duckdb.table('data/a.csv')
#(materialize) name="t_first"
source: first is raw extend { primary_key: k }
`;
const extract = (query: string) => `
#(extract) into="credible.copy"
query: copy_extract is ${query}
`;

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment | undefined;
let lake: FileLake;
let attached: { mockRestore(): void };

beforeEach(async () => {
   await __setPackageLoadPoolForTests(null);
   lake = await fileLake("credible");
   await lake.query("CREATE SCHEMA credible.extracts");
   // The managed connection of that name is only looked at, never read: an
   // empty catalog, since a file catalog takes one writer.
   attached = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`,
         );
         return true;
      },
   );
});

afterEach(async () => {
   await env?.closeAllConnections().catch(() => undefined);
   await disposeTempStorage({ db, root });
   attached.mockRestore();
   lake.restore();
   await __setPackageLoadPoolForTests(null);
});

/** The tables the extract was built from, or why it was not. */
const builtFrom = async (model: string): Promise<string[] | string> => {
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("eoct-", {
      id: "env-1",
      name: ENV,
   }));
   writePackageFiles(
      path.join(envPath, PKG),
      { "model.malloy": MODEL + model, "data/a.csv": "k,v\n1,10\n2,20\n" },
      { manifest: { name: PKG, description: "fixture" } },
   );
   env = await Environment.create(
      ENV,
      envPath,
      [{ ...lake.destination, managed: true }] as never,
      [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   );
   await env.addPackage(PKG);
   const { manifest } = await runToSettled(
      serviceOverEnvironment(
         () => repo,
         () => env!,
      ),
      repo,
      ENV,
      PKG,
      60_000,
      { forceRefresh: true },
   );
   const failed = Object.values(manifest?.failures ?? {});
   if (failed.length > 0) return failed.map((f) => f.reason).join("; ");
   const built = Object.values(manifest?.entries ?? {}).find(
      (e) => e.sourceName === "copy_extract",
   );
   return (built?.extract?.upstreams ?? [])
      .flatMap((u) => (u.kind === "stored" ? [u.physicalTableName] : []))
      .sort();
};

const SECOND = `#(materialize) name="t_second"
source: next is first -> { select: k, v }
`;

it("builds from a stored source over another one", async () => {
   expect(await builtFrom(SECOND + extract("next -> { select: k }"))).toEqual([
      "t_second",
   ]);
}, 120_000);

it("builds from an extension of it", async () => {
   expect(
      await builtFrom(
         SECOND +
            extract(
               "next extend { dimension: w is v * 2 } -> { select: k, w }",
            ),
      ),
   ).toEqual(["t_second"]);
}, 120_000);

it("builds from a stored extension of a stored source", async () => {
   expect(
      await builtFrom(
         `#(materialize) name="t_second"
source: next is first extend { dimension: w is v * 2 }
` + extract("next -> { select: k, w }"),
      ),
   ).toEqual(["t_second"]);
}, 120_000);

it("builds from a stored query over a stored source", async () => {
   expect(
      await builtFrom(
         `#(materialize) name="t_second"
query: next_q is first -> { select: k, v }
` + extract("next_q -> { select: k }"),
      ),
   ).toEqual(["t_second"]);
}, 120_000);

it("builds from a stored source over one with a rollup", async () => {
   expect(
      await builtFrom(
         `source: rolled is raw extend {
   #(rollup) grain=["k"]
   measure: total is v.sum()
}
#(materialize) name="t_second"
source: next is rolled -> { group_by: k; aggregate: total }
` + extract("next -> { select: k, total }"),
      ),
   ).toEqual(["t_second"]);
}, 120_000);

it("builds from both where the query reads the inner one itself too", async () => {
   expect(
      await builtFrom(
         SECOND +
            extract(
               "next extend { join_one: first on k = first.k } -> { select: k, fv is first.v }",
            ),
      ),
   ).toEqual(["t_first", "t_second"]);
}, 120_000);
