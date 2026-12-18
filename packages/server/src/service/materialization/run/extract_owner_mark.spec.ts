// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The owner mark on an extract's tables (`malloy-publisher:table
 * owner=<env>/<pkg>`), over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts): a full generation, a delta and the address's
 * head table carry it, a same-valued mark still alters its table in the
 * snapshot, and the drop route never takes it as proof.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { type ExtractBuildContext } from "./extract_build";
import { headTableName, snapshotsChangingTables } from "./extract_catalog";
import { packageOwner, parseOwnedTableMark } from "./table_mark_sql";
import { markedFor, ownedTableComment } from "./table_ownership";

const ADDRESS = "events__x0123456789abcdef";
const G1_TABLE = `${ADDRESS}__g1`;
const HEAD_TABLE = headTableName(ADDRESS);
const OWNER = packageOwner("e1", "pkg");

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

const origin = (rows: [number, string][]) =>
   `SELECT * FROM (VALUES ${rows
      .map(([id, w]) => `(${id}::BIGINT, ${w}::BIGINT)`)
      .join(", ")}) t(id, w)`;

function planned(incremental?: PlannedExtract["incremental"]): PlannedExtract {
   return {
      sourceEntityId: ADDRESS,
      sourceID: "events_extract@a.malloy",
      target: "credible.events",
      connection: "credible",
      table: "events",
      address: ADDRESS,
      queryName: "events_extract",
      modelPath: "a.malloy",
      line: 0,
      destination: { name: "lake", schema: "main" },
      originConnection: "pg",
      originDialect: "postgres",
      sql: "SELECT * FROM origin_rows",
      columns: [
         { name: "id", type: "number" },
         { name: "w", type: "number" },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...(incremental ? { incremental } : {}),
   };
}

function context(rows: () => string): ExtractBuildContext {
   return {
      owner: OWNER,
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
         read: async (_session, _type, _handle, sql) => ({
            selectSQL: sql.replace(
               "FROM origin_rows",
               `FROM (${rows()}) origin_rows`,
            ),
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
}

function checkedOrder(
   p: PlannedExtract,
   generation: number,
   base?: ManifestEntry,
) {
   return checkExtractInstructions(
      [
         {
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `m-${generation}`,
            physicalTableName: base
               ? base.physicalTableName
               : `${p.address}__g${generation}`,
            destination: "lake",
            extract: {
               generation,
               ...(base
                  ? {
                       mode: "incremental" as const,
                       base: {
                          generation: base.generation!,
                          entry: base,
                       },
                    }
                  : {}),
            },
         },
      ],
      [p],
   );
}

async function build(
   p: PlannedExtract,
   generation: number,
   ctx: ExtractBuildContext,
   base?: ManifestEntry,
) {
   const checked = checkedOrder(p, generation, base);
   expect(checked.problems).toEqual([]);
   const result = await buildExtracts(checked.extracts, ctx);
   expect(result.failures[p.sourceEntityId]).toBeUndefined();
   return result.entries[p.sourceEntityId];
}

/** The comment a table of the lake carries now. */
async function commentOf(table: string): Promise<unknown> {
   const [row] = await lake.query(
      `SELECT comment FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = '${table}'`,
   );
   return row?.comment;
}

/** The snapshots that changed `table`, as the catalog records them. */
async function snapshotsChanging(table: string): Promise<number[]> {
   const changing = await snapshotsChangingTables(
      (sql) => lake.query(sql),
      "lake",
      undefined,
      "main",
      [table],
   );
   return changing.get(table) ?? [];
}

describe("an extract's tables carry the package's owner mark", () => {
   it("marks a full generation's table and the address's head table", async () => {
      const g1 = await build(
         planned(),
         1,
         context(() => origin([[1, "10"]])),
      );
      expect(parseOwnedTableMark(await commentOf(G1_TABLE))).toEqual({
         owner: OWNER,
      });
      expect(parseOwnedTableMark(await commentOf(HEAD_TABLE))).toEqual({
         owner: OWNER,
      });
      // The generation's own snapshot is the one that made the table, mark and all.
      expect(await snapshotsChanging(G1_TABLE)).toEqual([
         g1.extract!.snapshot!,
      ]);
   });

   it("keeps the mark on a delta, whose snapshot alters the table and the head", async () => {
      const p = planned({ watermark: "w" });
      let rows = origin([
         [1, "10"],
         [2, "20"],
      ]);
      const ctx = context(() => rows);
      const g1 = await build(p, 1, ctx);
      rows = origin([
         [2, "20"],
         [3, "30"],
      ]);
      const g2 = await build(p, 2, ctx, g1);
      expect(parseOwnedTableMark(await commentOf(G1_TABLE))).toEqual({
         owner: OWNER,
      });
      expect(await snapshotsChanging(G1_TABLE)).toContain(
         g2.extract!.snapshot!,
      );
      expect(await snapshotsChanging(HEAD_TABLE)).toContain(
         g2.extract!.snapshot!,
      );
   });

   it("lists a table in a snapshot's changes for a mark that changes nothing", async () => {
      await build(
         planned(),
         1,
         context(() => origin([[1, "10"]])),
      );
      const [before] = await lake.query(
         "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
      );
      const [after] = await lake.query(
         `COMMENT ON TABLE lake.main.${G1_TABLE} IS '${ownedTableComment(OWNER)}'`,
         "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
      );
      expect(Number(after.s)).toBeGreaterThan(Number(before.s));
      expect(await snapshotsChanging(G1_TABLE)).toContain(Number(after.s));
   });

   it("never lets the drop route take a generation's mark as proof", async () => {
      await build(
         planned(),
         1,
         context(() => origin([[1, "10"]])),
      );
      const rows = [
         {
            kind: "BASE TABLE",
            comment: await commentOf(G1_TABLE),
            location_database: "lake",
            location_schema: "main",
            location_name: G1_TABLE,
         },
      ];
      // The in-transaction mark names no table=, so only a run record proves it.
      expect(markedFor(rows, OWNER)).toEqual({ state: "unmarked" });
   });

   it("fails the claim when the head table has been emptied", async () => {
      const p = planned();
      const ctx = context(() => origin([[1, "10"]]));
      await build(p, 1, ctx);
      await lake.query(`DELETE FROM lake.main.${HEAD_TABLE}`);
      const result = await buildExtracts(checkedOrder(p, 2).extracts, ctx);
      expect(result.entries[p.sourceEntityId]).toBeUndefined();
      expect(result.failures[p.sourceEntityId].reason).toContain(
         "head table of events__x0123456789abcdef does not hold its one row",
      );
   });
});
