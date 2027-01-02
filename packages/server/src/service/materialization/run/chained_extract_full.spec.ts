// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A chained incremental extract always builds a full generation
 * (docs/extracts.md, "A chained extract builds in full"), over a DuckLake
 * destination on local files (test_helpers/extract_lake.ts): `A` is an
 * incremental extract of a stubbed Postgres origin, `B` an incremental
 * extract chained on it, on the same watermark and merge key. A delta of
 * `B` from its own mark would miss what `A` restated, and what landed in
 * `A` late, below that mark; a full build of `B` equals `A`.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { InputCheckPendingError } from "../../../errors";
import { logger } from "../../../logger";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { autoMode, type PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { autoExtractOrders } from "./extract_auto_orders";
import { extractBuilder, type ExtractBuildContext } from "./extract_build";

const A = "orders__x0123456789abcdef";
const B = "orders_copy__x0123456789abcdef";

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

const COLUMNS = [
   { name: "id", type: "number" },
   { name: "updated_at", type: "timestamp" },
   { name: "amount", type: "number" },
];

function base(over: Partial<PlannedExtract>): PlannedExtract {
   return {
      sourceEntityId: A,
      sourceID: "orders_extract@a.malloy",
      target: "credible.orders",
      connection: "credible",
      table: "orders",
      address: A,
      queryName: "orders_extract",
      modelPath: "a.malloy",
      line: 0,
      destination: { name: "lake", schema: "main" },
      originConnection: "pg",
      originDialect: "postgres",
      sql: "SELECT * FROM origin_rows",
      columns: COLUMNS,
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...over,
   };
}

/** `A`: incremental on `updated_at`, merged by `id`, two days of lookback. */
const upstream = base({
   incremental: {
      watermark: "updated_at",
      mergeKey: "id",
      lookbackSeconds: 2 * 86_400,
   },
});

/** `B`: chained on `A`, the same watermark and merge key, no lookback. */
const chained = base({
   sourceEntityId: B,
   sourceID: "orders_copy@a.malloy",
   target: "credible.orders_copy",
   table: "orders_copy",
   address: B,
   queryName: "orders_copy",
   originConnection: "credible",
   originDialect: "duckdb",
   sql: `SELECT base."id" AS "id", base."updated_at" AS "updated_at", base."amount" AS "amount" FROM "lake"."main"."${A}" AS base`,
   upstreams: ["credible.orders"],
   upstreamAddresses: { "credible.orders": A },
   incremental: { watermark: "updated_at", mergeKey: "id" },
});

type Row = [id: number, updatedAt: string, amount: string];

/** The first build's origin: B's mark after it is 2026-01-05. */
const FIRST: Row[] = [
   [1, "2026-01-01", "1.00"],
   [2, "2026-01-05", "2.00"],
];
/**
 * The second's: id 1 restated below B's mark (inside A's lookback), a late
 * id 3 below it, and a new id 4 above it.
 */
const SECOND: Row[] = [
   [1, "2026-01-04", "9.99"],
   [2, "2026-01-05", "2.00"],
   [3, "2026-01-04", "3.00"],
   [4, "2026-01-06", "4.00"],
];

const originOf = (rows: Row[]) =>
   `SELECT * FROM (VALUES ${rows
      .map(
         ([id, at, amount]) =>
            `(${id}::BIGINT, TIMESTAMP '${at} 00:00:00', ${amount}::DECIMAL(12,2))`,
      )
      .join(", ")}) t(id, updated_at, amount)`;

/** A build context whose origin answers `rows()` for `origin_rows`. */
function context(rows: () => Row[]): ExtractBuildContext {
   return {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      // The extract schema is `main` here, so no other schema is managed.
      managedSchemas: async () => new Set(),
      deps: {
         federate: async () => ({
            handle: "wh",
            sourceType: "postgres" as const,
            close: async () => {},
         }),
         read: async (_session, _type, _handle, sql) => ({
            selectSQL: sql.replace(
               "FROM origin_rows",
               `FROM (${originOf(rows())}) origin_rows`,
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

/** A host's instruction for `p`: full, or incremental onto `prior`. */
function instruction(
   p: PlannedExtract,
   generation: number,
   prior?: ManifestEntry,
): BuildInstruction {
   return {
      sourceEntityId: p.sourceEntityId,
      materializedTableId: `m-${p.address}-${generation}`,
      physicalTableName: prior
         ? prior.physicalTableName
         : `${p.address}__g${generation}`,
      destination: "lake",
      generation,
      extract: {
         ...(prior
            ? {
                 mode: "incremental" as const,
                 base: { generation: prior.generation!, entry: prior },
              }
            : {}),
      },
   };
}

/** Build `instructions` as a host's run does, A before B. */
async function hostRun(
   instructions: BuildInstruction[],
   ctx: ExtractBuildContext,
) {
   const checked = checkExtractInstructions(instructions, [upstream, chained]);
   expect(checked.problems).toEqual([]);
   const result = await buildExtracts(checked.extracts, ctx);
   expect(result.failures).toEqual({});
   return result.entries;
}

/** An entry's rows, as `id:amount`, ordered by id. */
async function rowsOf(entry: ManifestEntry): Promise<string[]> {
   const rows = await lake.query(
      `SELECT id::INTEGER AS id, amount::VARCHAR AS amount FROM lake.main."${entry.physicalTableName}" AT (VERSION => ${entry.extract!.snapshot!}) ORDER BY id`,
   );
   return rows.map((r) => `${String(r.id)}:${String(r.amount)}`);
}

const EXPECTED = ["1:9.99", "2:2.00", "3:3.00", "4:4.00"];

describe("a chained incremental extract", () => {
   it("builds full on a host's incremental instruction, so it equals its upstream after a restatement and a late row", async () => {
      let rows = FIRST;
      const ctx = context(() => rows);
      const first = await hostRun(
         [instruction(upstream, 1), instruction(chained, 1)],
         ctx,
      );
      expect(await rowsOf(first[B])).toEqual(["1:1.00", "2:2.00"]);
      rows = SECOND;
      const info = spyOn(logger, "info");
      try {
         const second = await hostRun(
            [
               instruction(upstream, 2, first[A]),
               instruction(chained, 2, first[B]),
            ],
            ctx,
         );
         // A extended itself: its lookback re-read ids 1 and 3.
         expect(second[A].physicalTableName).toBe(`${A}__g1`);
         expect(await rowsOf(second[A])).toEqual(EXPECTED);
         // B, asked for a delta, wrote generation 2 in full, and equals A.
         expect(second[B].physicalTableName).toBe(`${B}__g2`);
         expect(second[B].generation).toBe(2);
         expect(second[B].extract?.base).toBeUndefined();
         expect(await rowsOf(second[B])).toEqual(EXPECTED);
         expect(info).toHaveBeenCalledWith(
            "Extract reads an upstream, so it builds a full generation",
            {
               target: chained.target,
               address: B,
               generation: 2,
               reason: "chained",
            },
         );
      } finally {
         info.mockRestore();
      }
   });

   it("is built after its upstream by a host's run, whatever the order of the instructions", async () => {
      const ctx = context(() => FIRST);
      const reversed = [instruction(chained, 1), instruction(upstream, 1)];
      const checked = checkExtractInstructions(reversed, [chained, upstream]);
      expect(checked.problems).toEqual([]);
      // The orders come as the instructions did; the builder places them.
      expect(checked.extracts.map((o) => o.planned.address)).toEqual([B, A]);
      expect(
         extractBuilder(checked.extracts, ctx)
            .nodes()
            .map((n) => n.order.planned.address),
      ).toEqual([A, B]);
      const result = await buildExtracts(checked.extracts, ctx);
      expect(result.failures).toEqual({});
      // B read the generation of A that this run built: it names it, and has its rows.
      expect(result.entries[B].extract?.upstreams).toMatchObject([
         { kind: "extract", target: upstream.target, generation: 1 },
      ]);
      expect(await rowsOf(result.entries[B])).toEqual(["1:1.00", "2:2.00"]);
   });

   it("is ordered full by a standalone run, so it equals its upstream after a restatement and a late row", async () => {
      let rows = FIRST;
      const ctx = { ...context(() => rows), reseedInRun: true };
      const run = async (prior: Record<string, ManifestEntry>) => {
         const orders = await autoExtractOrders([upstream, chained], prior, {
            environment: ctx.environment,
            runId: "run",
            reseed: false,
         });
         const result = await buildExtracts(orders, ctx);
         expect(result.failures).toEqual({});
         return { orders, entries: result.entries };
      };
      const first = await run({});
      rows = SECOND;
      const second = await run(first.entries);
      const modes = Object.fromEntries(
         second.orders.map((o) => [o.planned.address, o.mode]),
      );
      expect(modes).toEqual({ [A]: "incremental", [B]: "full" });
      expect(await rowsOf(second.entries[A])).toEqual(EXPECTED);
      expect(second.entries[B].physicalTableName).toBe(`${B}__g2`);
      expect(await rowsOf(second.entries[B])).toEqual(EXPECTED);
   });

   it("is ordered beside an upstream that is not decided yet, which the run then fails, and without one refused for good", async () => {
      const refusal = { code: "extract-origin-incompatible", message: "m" };
      const ordered = async (over: Partial<PlannedExtract>) =>
         (
            await autoExtractOrders(
               [{ ...upstream, ...over }, chained],
               {},
               {
                  environment: context(() => FIRST).environment,
                  runId: "run",
                  reseed: false,
               },
            )
         ).map(({ planned }) => planned.address);
      expect(
         await ordered({ refusal: { ...refusal, undecided: "build" } }),
      ).toEqual([A, B]);
      expect(await ordered({ refusal })).toEqual([B]);
   });

   it("is never planned incremental, whatever its prior generation; an extract of an origin still is", () => {
      const prior = {
         target: chained.target,
         address: B,
         generation: 1,
         table: `${B}__g1`,
         snapshot: 1,
      };
      const options = { reseed: false, tableHeld: () => true };
      const chainedFull = {
         mode: "full",
         reason: "upstream_generation_skipped",
      } as const;
      expect(autoMode(chained, prior, options)).toEqual(chainedFull);
      expect(
         autoMode(
            {
               ...chained,
               upstreams: [],
               storedUpstreams: [{ sourceID: "s@a.malloy" }] as never,
            },
            prior,
            options,
         ),
      ).toEqual(chainedFull);
      expect(autoMode({ ...chained, upstreams: [] }, prior, options)).toEqual({
         mode: "incremental",
         base: 1,
      });
   });
});

it("fails B for the input that stopped A, and for A alone where something else did", async () => {
   const orders = checkExtractInstructions(
      [instruction(upstream, 1), instruction(chained, 1)],
      [upstream, chained],
   ).extracts;
   const refused = await buildExtracts(orders, {
      ...context(() => FIRST),
      refusedInput: ({ queryName }) =>
         queryName === upstream.queryName
            ? new InputCheckPendingError(queryName)
            : undefined,
   });
   expect(refused.entries).toEqual({});
   for (const address of [A, B]) {
      expect(refused.failures[address]).toMatchObject({
         code: "source_refused",
         retryable: true,
      });
   }
   const broken = await buildExtracts(orders, {
      ...context(() => FIRST),
      packageFilesChanged: async ({ queryName }) =>
         queryName === upstream.queryName ? "data.csv" : undefined,
   });
   expect(broken.failures[B]!.code).toBeUndefined();
   expect(broken.failures[B]!.reason).toContain(
      "its upstream credible.orders failed to build in this run",
   );
});
