// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What tells one build of an extract from every other: the id each build
 * writes in its commit's message. A destination whose server gets another
 * address may be the same catalog, a copy of it, or another catalog with the
 * same names, and a generation's table, number and snapshot can be equal in
 * all three. Real builds, over the lake a spec opens: a catalog in a DuckDB
 * file (extract_build_mark.spec.ts) or in Postgres
 * (tests/integration/extracts/extract_build_mark.integration.spec.ts).
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import type { PlannedExtract } from "../service/materialization/domain/extract_generation";
import { checkExtractInstructions } from "../service/materialization/domain/extract_instructions";
import {
   tagCommitSql,
   taggedSnapshots,
} from "../service/materialization/domain/extract_snapshots";
import type { ManifestEntry } from "../service/materialization/domain/types";
import type { ExtractBuildContext } from "../service/materialization/run/extract_build";
import { snapshotsChangingTables } from "../service/materialization/run/extract_catalog";
import { buildExtracts } from "./extract_builds";
import { FIRST_CATALOG, type MovableLake } from "./extract_lake";

export const ADDRESS = "orders__x0123456789abcdef";

const planned: PlannedExtract = {
   sourceEntityId: ADDRESS,
   sourceID: "orders_extract@a.malloy",
   target: "credible.orders",
   connection: "credible",
   table: "orders",
   address: ADDRESS,
   queryName: "orders_extract",
   modelPath: "a.malloy",
   line: 0,
   destination: { name: "lake", schema: "main" },
   originConnection: "pg",
   originDialect: "postgres",
   sql: "SELECT id, updated_at FROM orders",
   columns: [
      { name: "id", type: "number" },
      { name: "updated_at", type: "timestamp" },
   ],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
   incremental: { watermark: "updated_at", mergeKey: "id" },
};

/** Build generation `generation`, one row of `id`; onto `base` when given. */
export async function buildIn(
   lake: MovableLake,
   generation: number,
   id: number,
   base?: ManifestEntry,
): Promise<ManifestEntry> {
   const context: ExtractBuildContext = {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(["main"]),
      deps: {
         federate: async () => ({
            handle: "wh",
            sourceType: "postgres" as const,
            close: async () => {},
         }),
         read: async () => ({
            selectSQL: `SELECT ${id}::BIGINT AS id, TIMESTAMP '2026-01-0${generation} 00:00:00' AS updated_at`,
            jobId: null,
            cost: null,
         }),
         numericColumns: async () => ({ columns: [], numeric: [] }),
      },
      originReads: new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) => sql,
               checks: [],
               findings: () => [],
            }),
         ],
      ]),
   };
   const checked = checkExtractInstructions(
      [
         {
            sourceEntityId: ADDRESS,
            materializedTableId: `m-${generation}`,
            physicalTableName:
               base?.physicalTableName ?? `${ADDRESS}__g${generation}`,
            destination: "lake",
            generation,
            extract: base
               ? {
                    mode: "incremental",
                    base: { generation: base.generation!, entry: base },
                 }
               : {},
         },
      ],
      [planned],
   );
   expect(checked.problems).toEqual([]);
   const result = await buildExtracts(checked.extracts, context);
   expect(result.failures).toEqual({});
   return result.entries[ADDRESS];
}

/** What the served catalog holds for `entry`: its build's id, and its rows. */
async function heldIn(lake: MovableLake, entry: ManifestEntry) {
   const table = entry.physicalTableName;
   const snapshot = entry.extract!.snapshot!;
   const run = (sql: string) => lake.query(sql);
   const tagged = (await taggedSnapshots(run, "lake", [ADDRESS])).find(
      (t) => t.snapshot === snapshot,
   );
   const changing = await snapshotsChangingTables(
      run,
      "lake",
      undefined,
      "main",
      [table],
   );
   const [read] = await run(
      `SELECT list(id::INTEGER ORDER BY id) AS ids FROM lake.main.${table} AT (VERSION => ${snapshot})`,
   );
   return {
      table,
      snapshot,
      generation: tagged?.generation,
      changedTable: changing.get(table)?.includes(snapshot),
      build: tagged?.nonce,
      ids: read.ids,
   };
}

/** The cases, each over a lake of its own that `open` makes, on {@link FIRST_CATALOG}. */
export function buildMarkCases(open: () => Promise<MovableLake>): void {
   let lake: MovableLake;
   const build = (generation: number, id: number, base?: ManifestEntry) =>
      buildIn(lake, generation, id, base);
   const held = (entry: ManifestEntry) => heldIn(lake, entry);

   beforeEach(async () => {
      lake = await open();
   });

   afterEach(async () => {
      await lake?.restore();
   });

   it("is the same in a copy of the catalog, also after the copy is built on", async () => {
      const g1 = await build(1, 1);
      const bound = await held(g1);
      expect(bound).toMatchObject({
         generation: 1,
         changedTable: true,
         ids: [1],
      });
      expect(bound.build).toBeString();
      await lake.copyCatalog("copy");
      await lake.serveCatalog("copy");
      expect(await held(g1)).toEqual(bound);
      const g2 = await build(2, 2, g1);
      expect(g2.physicalTableName).toBe(g1.physicalTableName);
      expect(await held(g1)).toEqual(bound);
      expect((await held(g2)).build).not.toBe(bound.build);
   });

   it("differs where a copy built the same generation at the same snapshot, in full or as a delta", async () => {
      const g1 = await build(1, 1);
      await lake.copyCatalog("full");
      await lake.copyCatalog("delta");
      const over = [
         { catalog: "full", base: undefined },
         { catalog: "delta", base: g1 },
      ];
      for (const { catalog, base } of over) {
         await lake.serveCatalog(FIRST_CATALOG);
         await lake.copyCatalog(`${catalog}-first`);
         await lake.serveCatalog(`${catalog}-first`);
         const bound = await held(await build(2, 2, base));
         await lake.serveCatalog(catalog);
         const other = await held(await build(2, 7, base));
         // All else a bind can compare is equal; the rows are not.
         expect({ ...other, build: "", ids: [] }).toEqual({
            ...bound,
            build: "",
            ids: [],
         });
         expect(other.ids).not.toEqual(bound.ids);
         expect(bound.build).toBeString();
         expect(other.build).toBeString();
         expect(other.build).not.toBe(bound.build);
      }
   });

   it("differs in an unrelated catalog that built the same address", async () => {
      const bound = await held(await build(1, 1));
      await lake.serveCatalog("unrelated");
      const other = await held(await build(1, 7));
      expect({ ...other, build: "", ids: [] }).toEqual({
         ...bound,
         build: "",
         ids: [],
      });
      expect(other.build).toBeString();
      expect(other.build).not.toBe(bound.build);
   });

   it("stays with its snapshot when the table's files are merged and other snapshots expire", async () => {
      const g1 = await build(1, 1);
      const g2 = await build(2, 2, g1);
      const bound = await held(g2);
      expect(bound.ids).toEqual([1, 2]);
      const files = async () =>
         (
            await lake.query(
               `FROM ducklake_list_files('lake', '${g2.physicalTableName}')`,
            )
         ).length;
      expect(await files()).toBe(2);
      await lake.query(
         `CALL ducklake_expire_snapshots('lake', versions => [${g1.extract!.snapshot}])`,
         `CALL ducklake_merge_adjacent_files('lake', '${g2.physicalTableName}')`,
      );
      expect(await files()).toBe(1);
      expect(await held(g2)).toEqual(bound);
      // The snapshot that expired took its id with it.
      expect(
         (
            await taggedSnapshots((sql) => lake.query(sql), "lake", [ADDRESS])
         ).map((t) => t.generation),
      ).toEqual([2]);
   });

   it("is absent from a commit that named none, which is then no build's", async () => {
      await lake.query(
         "BEGIN TRANSACTION",
         `CREATE TABLE lake.main.${ADDRESS}__g1 AS SELECT 1::BIGINT AS id`,
         tagCommitSql("lake", ADDRESS, 1),
         "COMMIT",
      );
      const tagged = await taggedSnapshots((sql) => lake.query(sql), "lake", [
         ADDRESS,
      ]);
      expect(tagged).toHaveLength(1);
      expect(tagged[0].nonce).toBeUndefined();
   });
}
