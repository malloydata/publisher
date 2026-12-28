// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `one` and `two` are stored in tables of their own and have the same SQL, so
 * Malloy has one key for both. A build that reads one of them reads that
 * source's table. A build that reads both reads neither's table: it reads what
 * they are built from. The table built is no newer than those it reads.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as path from "path";
import { logger } from "../../../logger";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { withNativeSchema } from "../../../test_helpers/host_manifest";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";

const ONE_AS_OF = "2026-01-01T00:00:00.000Z";
const TWO_AS_OF = "2026-01-02T00:00:00.000Z";
const SAME = "orders -> { group_by: region; aggregate: t is count() }";
const WINDOW = " freshness.window=2s freshness.fallback=live";
/** More of the model, declared before `reader` or after it. */
type Beside = { before?: string; after?: string };
const modelOf = (
   reader: string,
   window = "",
   beside: Beside = {},
) => `##! experimental { persistence }
source: orders is warehouse.table('orders')
#(materialize) name="one"
source: one is ${SAME}
#(materialize) name="two"${window}
source: two is ${SAME}
source: more is two extend { measure: total is t.sum() }
${beside.before ?? ""}#(materialize) name="reader"${window}
source: reader is ${reader}
${beside.after ?? ""}`;
const JOIN_TWO = "join_one: two on region = two.region";

/** What the build of `reader` reads, and the values of its one row. */
interface Read {
   tables: string[];
   values: number[];
}
/** `reader`'s definition, with the one source it reads, or both. */
const SHAPES: Record<string, { reader: string; reads: ("one" | "two")[] }> = {
   "over the first": {
      reader: "one -> { aggregate: s is t.sum() }",
      reads: ["one"],
   },
   "over the second": {
      reader: "two -> { aggregate: s is t.sum() }",
      reads: ["two"],
   },
   "over an extension of the second": {
      reader: "more -> { aggregate: s is total }",
      reads: ["two"],
   },
   "joining the second": {
      reader: `orders extend { ${JOIN_TWO} } -> { group_by: s is two.t }`,
      reads: ["two"],
   },
   "joining both": {
      reader: `orders extend { join_one: one on region = one.region
         ${JOIN_TWO} } -> { group_by: a is one.t, b is two.t }`,
      reads: ["one", "two"],
   },
};
const HOST_ROWS = { one: 111, two: 222 };

interface Warehouse {
   runSQL(sql: string): Promise<{ rows: Record<string, unknown>[] }>;
}

let storage: TempStorage;
let environment: Environment;
let restore: () => void;
beforeEach(async () => {
   ({ restore } = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }));
   await __setPackageLoadPoolForTests(null);
   storage = await openTempStorage("same-sql-", { id: "env-1", name: "e1" });
   environment = await Environment.create("e1", storage.envPath, [
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 1" },
      } as never,
   ]);
});
afterEach(async () => {
   await environment.closeAllConnections().catch(() => undefined);
   await disposeTempStorage(storage);
   restore();
   await __setPackageLoadPoolForTests(null);
});

/** The package with `reader`, over three `east` orders and the host's tables. */
async function open(reader: string, window?: string, beside?: Beside) {
   const warehouse = (await environment.getMalloyConnection(
      "warehouse",
   )) as unknown as Warehouse;
   await warehouse.runSQL(
      "CREATE TABLE orders AS SELECT 'east' AS region FROM range(3)",
   );
   for (const [source, rows] of Object.entries(HOST_ROWS)) {
      await warehouse.runSQL(
         `CREATE TABLE host_${source} AS SELECT 'east' AS region, ${rows}::BIGINT AS t`,
      );
   }
   writePackageFiles(
      path.join(storage.envPath, "pkg"),
      { "m.malloy": modelOf(reader, window, beside) },
      { manifest: { name: "pkg", description: "d" } },
   );
   await environment.addPackage("pkg");
   const pkg = await environment.getPackage(parsePackageName("pkg"), false);
   const planned = Object.values(pkg.getBuildPlan()!.sources!);
   return {
      warehouse,
      addressOf: (source: string) =>
         planned.find(({ name }) => name === source)!.sourceEntityId!,
   };
}

/** Runs the package's build with `options`, and says what `reader`'s read. */
async function built(warehouse: Warehouse, options: object = {}) {
   const warned = spyOn(logger, "warn");
   let run: Materialization;
   let live: boolean;
   try {
      run = await runToSettled(
         serviceOverEnvironment(
            () => storage.repo,
            () => environment,
         ),
         storage.repo,
         "e1",
         "pkg",
         60_000,
         options as never,
      );
      live = warned.mock.calls.some(([said]) =>
         String(said).includes("cannot tell which source it reads"),
      );
   } finally {
      warned.mockRestore();
   }
   const entries = Object.values(run.manifest?.entries ?? {});
   const failures = Object.values(run.manifest?.failures ?? {});
   const entry = entries.find(({ sourceName }) => sourceName === "reader");
   if (failures.length > 0 || !entry) {
      return { failed: failures.map(({ reason }) => String(reason)) };
   }
   const { rows } = await warehouse.runSQL(
      `SELECT * FROM ${entry.physicalTableName}`,
   );
   return {
      live,
      read: {
         tables: (entry.builtFrom ?? []).map((t) => t.physicalTableName).sort(),
         values: rows.flatMap((row) => Object.values(row).map(Number)),
      } satisfies Read as Read,
      reuse: entry.upstreamReuse,
      dataAsOf: entry.dataAsOf,
      agesRead: (entry.builtFrom ?? []).map(
         ({ sourceEntityId }) =>
            run.manifest!.entries![sourceEntityId].dataAsOf,
      ),
   };
}

/** A host's build of `reader`, over the tables it names for `sources`. */
const hostBuild =
   (sources: ("one" | "two")[]) => (addressOf: (source: string) => string) => ({
      buildInstructions: [
         {
            sourceEntityId: addressOf("reader"),
            physicalTableName: "reader_g2",
            materializedTableId: "mt-reader",
            generation: 2,
            realization: "COPY",
         },
      ],
      referenceManifest: sources.map((source) => ({
         ...withNativeSchema(
            {
               sourceEntityId: addressOf(source),
               physicalTableName: `host_${source}`,
               connectionName: "warehouse",
            },
            [
               { name: "region", type: "VARCHAR" },
               { name: "t", type: "BIGINT" },
            ],
         ),
         dataAsOf: source === "one" ? ONE_AS_OF : TWO_AS_OF,
      })),
   });

for (const [label, { reader, reads }] of Object.entries(SHAPES)) {
   describe(`a stored source ${label} of two with the same SQL`, () => {
      const [source] = reads;
      const both = reads.length === 2;

      it("is built from the table of the source it names", async () => {
         const { warehouse } = await open(reader);
         const run = await built(warehouse);
         expect(run).toMatchObject({
            live: both,
            reuse: both ? undefined : "reused",
            read: both
               ? { tables: [], values: [3, 3] }
               : { tables: [source], values: [3] },
         });
         if (!both) expect(run.agesRead).toEqual([run.dataAsOf]);
      }, 60_000);

      for (const given of [
         ["one", "two"],
         ["two", "one"],
         ["two"],
         ["one"],
      ] as ("one" | "two")[][]) {
         it(`is built from that source's where a host names a table for ${given.join(" and ")}`, async () => {
            const { warehouse, addressOf } = await open(reader);
            const run = await built(warehouse, hostBuild(given)(addressOf));
            if (both) {
               expect(run).toMatchObject({
                  live: true,
                  read: { tables: [], values: [3, 3] },
                  // As old as the oldest that it could have read.
                  dataAsOf: given.includes("one") ? ONE_AS_OF : TWO_AS_OF,
               });
            } else if (given.includes(source)) {
               expect(run).toEqual({
                  live: false,
                  reuse: "reused",
                  read: {
                     tables: [`host_${source}`],
                     values: [HOST_ROWS[source]],
                  },
                  dataAsOf: source === "one" ? ONE_AS_OF : TWO_AS_OF,
                  agesRead: [source === "one" ? ONE_AS_OF : TWO_AS_OF],
               });
            } else {
               expect(run.failed).toHaveLength(1);
               expect(run.failed![0]).toMatch(
                  /upstream '(one|two|more)'.* has no table/,
               );
            }
         }, 60_000);
      }
   });
}

describe("a stored source over the second of two with the same SQL, with a freshness window", () => {
   it("is rebuilt with the rows of the second, where the first is kept", async () => {
      const { warehouse } = await open(
         SHAPES["over the second"].reader,
         WINDOW,
      );
      const total = async (table: string) =>
         Number((await warehouse.runSQL(`SELECT t FROM ${table}`)).rows[0].t);
      expect((await built(warehouse)).read?.values).toEqual([3]);
      await warehouse.runSQL("INSERT INTO orders VALUES ('east'), ('east')");
      await new Promise((resolve) => setTimeout(resolve, 2_500));

      const again = await built(warehouse);
      expect([await total("one"), await total("two")]).toEqual([3, 5]);
      expect(again.read).toEqual({ tables: ["two"], values: [5] });
      expect(again.agesRead).toEqual([again.dataAsOf]);
   }, 60_000);
});

describe("a stored source that joins both of two with the same SQL", () => {
   it("is built with the current rows for both, where a run names the second alone", async () => {
      const { warehouse } = await open(SHAPES["joining both"].reader);
      await built(warehouse);
      await warehouse.runSQL("INSERT INTO orders VALUES ('east'), ('east')");
      const again = await built(warehouse, {
         sourceNames: ["two", "reader"],
         forceRefresh: true,
      });
      expect(again).toMatchObject({
         live: true,
         read: { tables: [], values: [5, 5] },
      });
   }, 60_000);
});

describe("a stored source that reads another whose table has a column of another type since", () => {
   for (const label of ["over the second", "joining the second"]) {
      it(`is refused by its author's name, ${label}`, async () => {
         const { warehouse, addressOf } = await open(SHAPES[label].reader);
         await warehouse.runSQL("ALTER TABLE host_two ALTER t TYPE VARCHAR");
         const { failed } = await built(
            warehouse,
            hostBuild(["two"])(addressOf),
         );
         expect(failed).toHaveLength(1);
         expect(failed![0]).toContain(
            "persisted upstream 'two' was not read from its table, since its column 't' was built as BIGINT and is now VARCHAR",
         );
      }, 60_000);
   }
});

describe("a stored source that reads the second of two with the same SQL, beside another one that does", () => {
   const OTHER = `#(materialize) name="other"
source: other is two -> { aggregate: m is t.max() }
`;
   for (const label of ["over the second", "joining the second"]) {
      for (const where of ["before", "after"] as const) {
         const beside = { [where]: OTHER };
         const { reader } = SHAPES[label];

         it(`reads the second's table, ${label}, with the other declared ${where} it`, async () => {
            const { warehouse, addressOf } = await open(reader, "", beside);
            expect((await built(warehouse)).read).toEqual({
               tables: ["two"],
               values: [3],
            });
            const run = await built(
               warehouse,
               hostBuild(["one", "two"])(addressOf),
            );
            expect(run).toMatchObject({
               live: false,
               read: { tables: ["host_two"], values: [HOST_ROWS.two] },
            });
         }, 60_000);

         it(`is refused for the second's changed column, ${label}, with the other declared ${where} it`, async () => {
            const { warehouse, addressOf } = await open(reader, "", beside);
            await warehouse.runSQL("ALTER TABLE host_two ALTER t TYPE HUGEINT");
            const { failed } = await built(
               warehouse,
               hostBuild(["one", "two"])(addressOf),
            );
            expect(failed).toHaveLength(1);
            expect(failed![0]).toContain(
               "persisted upstream 'two' was not read from its table, since its column 't' was built as BIGINT and is now HUGEINT",
            );
         }, 60_000);
      }
   }
});
