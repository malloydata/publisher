// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over a stored table whose build an input stopped only once it
 * had begun (docs/inputs.md, §5): it fails for that input too, and the run
 * keeps the entry of the generation built last, as when the input is refused
 * before the run claims a table. A run through the service, into a DuckLake
 * on local files.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as path from "path";
import { InputCheckPendingError } from "../../../errors";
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
import { Package } from "../../package/package";

const ENV = "e1";
const PKG = parsePackageName("pa");
const MODEL = `##! experimental { persistence }
#(materialize) name="t_a"
source: a is duckdb.table('data/a.csv') -> { group_by: k; aggregate: n is count() }
#(materialize) name="t_other"
source: other is duckdb.table('data/a.csv') -> { group_by: k }

#(extract) into="credible.first" freshness.window="1h"
query: first_extract is a -> { group_by: k, n }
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
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("eosb-", {
      id: "env-1",
      name: ENV,
   }));
   writePackageFiles(
      path.join(envPath, PKG),
      { "model.malloy": MODEL, "data/a.csv": "k\n1\n" },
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
});

afterEach(async () => {
   await env?.closeAllConnections().catch(() => undefined);
   await disposeTempStorage({ db, root });
   attached.mockRestore();
   lake.restore();
   await __setPackageLoadPoolForTests(null);
});

/** A run of `sourceNames`, or of everything: its entries and failures, by name. */
const run = async (...sourceNames: string[]) => {
   const { manifest } = await runToSettled(
      serviceOverEnvironment(
         () => repo,
         () => env!,
      ),
      repo,
      ENV,
      PKG,
      60_000,
      {
         forceRefresh: true,
         ...(sourceNames.length > 0 ? { sourceNames } : {}),
      },
   );
   return {
      entries: Object.fromEntries(
         Object.values(manifest?.entries ?? {}).map((e) => [e.sourceName, e]),
      ),
      failures: Object.fromEntries(
         Object.values(manifest?.failures ?? {}).map((f) => [f.sourceName, f]),
      ),
   };
};

it("keeps the extract's entry, and fails it for the input that stopped the table", async () => {
   const first = await run();
   expect(first.failures).toEqual({});
   const names = ["a", "first_extract"];
   expect(Object.keys(first.entries)).toEqual(
      expect.arrayContaining([...names, "other"]),
   );

   let asks = 0;
   const refusal = spyOn(Package.prototype, "buildRefusal").mockImplementation(
      ((name: string) =>
         // The run's own check passes; the one before the swap does not.
         name === "a" && ++asks === 2
            ? new InputCheckPendingError("a")
            : undefined) as never,
   );
   try {
      const next = await run();
      expect(asks).toBe(2);
      expect(Object.keys(next.failures).sort()).toEqual(names);
      for (const name of names) {
         expect(next.failures[name]).toMatchObject({
            code: "source_refused",
            retryable: true,
         });
         expect(next.entries[name]).toEqual(first.entries[name]!);
      }
      expect(next.entries.other!.builtAt).not.toBe(
         first.entries.other!.builtAt,
      );
   } finally {
      refusal.mockRestore();
   }
}, 120_000);

it("gives an extract the age of a table that its run leaves untouched", async () => {
   const first = await run();
   const next = await run("first_extract");
   expect(next.failures).toEqual({});
   expect(next.entries.a!.dataAsOf).toBe(first.entries.a!.dataAsOf!);
   expect(next.entries.first_extract!.generation).toBe(2);
   expect(next.entries.first_extract!.dataAsOf).toBe(
      first.entries.a!.dataAsOf!,
   );
}, 120_000);
