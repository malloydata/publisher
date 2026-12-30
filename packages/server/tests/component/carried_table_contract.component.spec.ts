// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table that an orchestrated run takes from the bound manifest
 * rather than builds: its entry keeps its column contract, so the next bind
 * serves it, and none of the key checks that passed, since the table may have
 * been rebuilt in place after the manifest was bound. An extension that reads
 * such a table with its inlined join_many put back is therefore refused,
 * unless this server's own store or the caller's reference holds the check.
 *
 * On DuckDB, through a real Environment. Two servers are two run stores over
 * one environment.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Materialization } from "../../src/storage/DatabaseInterface";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { heldModel } from "../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";
const LEAF = "leaf:segs.seg_id";

const MODEL = `##! experimental { persistence }
source: segs is warehouse.table('main.segs') extend { primary_key: seg_id }

#(materialize) inline=["segs"]
source: flights is warehouse.table('main.flights') extend {
  primary_key: id
  join_many: segs on segs.flight_id = id
  measure: flight_count is count()
}

#(materialize)
source: ext is flights extend { dimension: late is id > 2 }

#(materialize)
source: other is warehouse.table('main.flights') extend { dimension: k is id + 1 }

#(materialize) name="t_base"
source: base is warehouse.table('main.flights') extend { dimension: k is id + 1 }

#(materialize) name="t_reader"
source: reader is base extend { dimension: j is k + 1 }
`;

const GOOD_SEGS = "(10, 1), (11, 1), (20, 2)";
/** One key NULL and one held twice, so the leaf key check fails. */
const BAD_SEGS = "(NULL, 1), (20, 1), (20, 2)";

interface Entry {
   sourceEntityId: string;
   sourceName?: string;
   physicalTableName: string;
   connectionName?: string;
   generation?: number;
   builtFrom?: { sourceEntityId: string; generation?: number }[];
   contract?: {
      columns: unknown[];
      keys?: Record<string, { unique: boolean }>;
   };
}
interface Manifest {
   entries?: Record<string, Entry>;
   failures?: Record<string, { sourceName?: string; code?: string }>;
}

const manifestOf = (m: Materialization) => (m.manifest ?? {}) as Manifest;
const entryOf = (m: Materialization, name: string) =>
   Object.values(manifestOf(m).entries ?? {}).find(
      (e) => e.sourceName === name || e.physicalTableName === `t_${name}`,
   );

describe("a stored table a run takes from the bound manifest", () => {
   let restore: () => void;
   let builder: TempStorage;
   let another: TempStorage;
   let env: Environment;
   /** The first run's entry for `flights`, as the host bound it. */
   let bound: Entry;

   const warehouse = async (sql: string) =>
      (await env.getMalloyConnection("warehouse")).runSQL(sql);
   const setSegs = (rows: string) =>
      warehouse(
         `CREATE OR REPLACE TABLE main.segs AS SELECT * FROM (VALUES ${rows}) AS t(seg_id, flight_id)`,
      );
   const pkg = (reload = false) =>
      env.getPackage(parsePackageName(PKG), reload);

   const run = async (
      server: TempStorage,
      name: string,
      generation: number,
      referenceManifest?: object[],
   ): Promise<Materialization> => {
      const source = Object.values(
         (await pkg()).getBuildPlan()?.sources ?? {},
      ).find((s) => s.name === name)!;
      return runToSettled(
         serviceOverEnvironment(
            () => server.repo,
            () => env,
         ),
         server.repo,
         ENV,
         PKG,
         60_000,
         {
            buildInstructions: [
               {
                  sourceEntityId: source.sourceEntityId,
                  sourceID: source.sourceID,
                  materializedTableId: `mt-${name}`,
                  physicalTableName: `t_${name}`,
                  generation,
                  realization: "COPY",
               },
            ],
            ...(referenceManifest ? { referenceManifest } : {}),
         } as never,
      );
   };

   /** Bind `m`'s manifest as a host does, and load the package over it. */
   const bind = async (m: Materialization) => {
      const location = path.join(builder.root, `${m.id}.json`);
      fs.writeFileSync(location, JSON.stringify(m.manifest));
      writePackageFiles(
         path.join(builder.envPath, PKG),
         { "m.malloy": MODEL },
         {
            manifest: {
               name: PKG,
               description: "fixture",
               manifestLocation: location,
            } as never,
         },
      );
      await pkg(true);
   };

   const ask = async (query: string) => {
      const result = await (await heldModel(await pkg(), "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: JSON.parse(JSON.stringify(result.compactResult)),
         servedBy: result.path?.servedBy?.kind,
      };
   };

   beforeEach(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      builder = await openTempStorage("carried-", { id: "env-1", name: ENV });
      another = await openTempStorage("carried-", { id: "env-1", name: ENV });
      writePackageFiles(
         path.join(builder.envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, builder.envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      await warehouse(
         "CREATE TABLE main.flights AS SELECT * FROM (VALUES (1, 'AA'), (2, 'UA'), (3, 'AA')) AS t(id, carrier)",
      );
      await setSegs(GOOD_SEGS);
      await env.addPackage(PKG);
      const first = await run(builder, "flights", 1);
      bound = entryOf(first, "flights")!;
      expect(bound.contract?.keys?.[LEAF]?.unique).toBe(true);
      await bind(first);
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(builder);
      await disposeTempStorage(another);
      restore();
      await freshLoadPool();
   });

   it("is kept by the next bind and answers an ordinary query", async () => {
      await bind(await run(builder, "other", 1));
      const second = await run(another, "flights", 2);
      await bind(second);
      // Out of band, so that only the stored tables still have rows.
      await warehouse("DELETE FROM main.flights");
      expect(
         await ask(
            "run: other -> { group_by: carrier; aggregate: n is count(), s is k.sum(); order_by: carrier }",
         ),
      ).toEqual({
         rows: [
            { carrier: "AA", n: 2, s: 6 },
            { carrier: "UA", n: 1, s: 3 },
         ],
         servedBy: "materialized",
      });
   });

   it("with an inlined join_many, is kept without its passed check: a query that needs none is served, a count through the join answers live", async () => {
      const second = await run(another, "other", 1);
      const carried = entryOf(second, "flights");
      expect(carried?.contract?.columns).toEqual(bound.contract!.columns);
      expect(carried?.contract?.keys?.[LEAF]).toBeUndefined();

      await bind(second);
      expect(
         await ask(
            "run: flights -> { group_by: carrier, seg is segs.seg_id; order_by: seg }",
         ),
      ).toMatchObject({ servedBy: "materialized" });
      expect(
         await ask("run: flights -> { aggregate: n is segs.count() }"),
      ).toEqual({ rows: [{ n: 3 }], servedBy: "live" });
   });

   it("that reads another stored table is rebuilt by a standalone run once that table was, never kept on its older rows", async () => {
      await bind(await run(builder, "base", 1));
      const both = await run(builder, "reader", 1);
      const built = entryOf(both, "reader")!;
      expect(built.builtFrom?.map((b) => b.generation)).toEqual([1]);
      await bind(both);

      // This server builds the upstream again, and takes the reader as bound.
      await warehouse("INSERT INTO main.flights VALUES (4, 'WN')");
      const rebuilt = await run(another, "base", 2);
      expect(entryOf(rebuilt, "reader")?.generation).toBe(1);

      // The host hands the package back: only then may a standalone run build.
      writePackageFiles(
         path.join(builder.envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      await pkg(true);
      const standalone = await runToSettled(
         serviceOverEnvironment(
            () => another.repo,
            () => env,
         ),
         another.repo,
         ENV,
         PKG,
         60_000,
         { sourceNames: ["reader"] },
      );
      expect([standalone.status, standalone.error]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(entryOf(standalone, "base")?.generation).toBe(2);
      const { rows } = await warehouse(
         "SELECT CAST(COUNT(*) AS INTEGER) AS n FROM t_reader",
      );
      expect(rows).toEqual([{ n: 4 }]);
      expect(entryOf(standalone, "reader")?.generation).toBe(2);
   });

   const reference = (named: object) => [
      {
         sourceEntityId: bound.sourceEntityId,
         physicalTableName: bound.physicalTableName,
         connectionName: "warehouse",
         ...named,
      },
   ];
   const named2 = () =>
      reference({ builtAddress: bound.sourceEntityId, generation: 2 });

   it.each([
      ["with no reference, on another server", "another", undefined],
      [
         "with no reference, on the server that rebuilt it",
         "builder",
         undefined,
      ],
      [
         "under a reference with no generation, on another server",
         "another",
         () => reference({}),
      ],
      [
         "under a reference with no generation, on the server that rebuilt it",
         "builder",
         () => reference({}),
      ],
      [
         "under a reference that names the rebuild, on another server",
         "another",
         named2,
      ],
      [
         "under a reference that names the rebuild, on the server that rebuilt it",
         "builder",
         named2,
      ],
   ] as const)(
      "builds no extension once rebuilt in place over a key that fails its check, %s",
      async (_label, on, references) => {
         await setSegs(BAD_SEGS);
         const rebuilt = await run(builder, "flights", 2);
         expect(
            entryOf(rebuilt, "flights")?.contract?.keys?.[LEAF]?.unique,
         ).toBe(false);

         // As a server that did not see the rebuild, or restarted since, has it.
         await pkg(true);
         const last = await run(
            on === "builder" ? builder : another,
            "ext",
            1,
            references?.(),
         );
         expect(entryOf(last, "ext")).toBeUndefined();
         expect(
            Object.values(manifestOf(last).failures ?? {}).map((f) => f.code),
         ).toEqual(["schema_incompatible"]);
         expect(
            entryOf(last, "flights")?.contract?.keys?.[LEAF]?.unique,
         ).not.toBe(true);
      },
   );

   it.each([
      ["under a reference that names that build", named2],
      ["with no reference", undefined],
   ])(
      "builds the extension on the server whose own rebuild passed the check, %s",
      async (_label, references) => {
         await run(builder, "flights", 2);
         await pkg(true);
         const last = await run(builder, "ext", 1, references?.());
         expect(manifestOf(last).failures ?? {}).toEqual({});
         expect(entryOf(last, "ext")).toBeDefined();
         expect(entryOf(last, "flights")?.contract?.keys?.[LEAF]?.unique).toBe(
            true,
         );
      },
   );
});
