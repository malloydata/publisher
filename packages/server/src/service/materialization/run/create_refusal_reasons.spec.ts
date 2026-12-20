// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every deterministic refusal of a materialization create's body or build
 * instructions answers 400 with `reason: BUILD_INSTRUCTIONS_INVALID`, the
 * message still naming the case, so a host branches on the reason, not on
 * prose.
 */

import { describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import type { components } from "../../../api";
import { MaterializationController } from "../../../controller/materialization.controller";
import { internalErrorToHttpError } from "../../../errors";
import type { MaterializationService } from "./materialization_service";
import { validateInstructions } from "./run_instructions";

type BuildPlan = components["schemas"]["BuildPlan"];

/** The answer a thrown error would get. */
function answerOf(error: unknown) {
   return internalErrorToHttpError(error as Error, { log: false });
}

async function refusalOfBody(body: Record<string, unknown>) {
   const service = {
      createMaterialization: sinon.stub().resolves({ id: "m1" }),
   } as unknown as MaterializationService;
   return new MaterializationController(service)
      .createMaterialization("env", "pkg", body)
      .then(
         () => undefined,
         (error: unknown) => error,
      );
}

const INSTRUCTION = {
   sourceEntityId: "e1",
   physicalTableName: "t1",
   realization: "COPY",
};

/** Two sources: `orders` (e1, not incremental) and `daily` (e2, incremental). */
const STALE_PLAN = {
   graphs: [],
   sources: {
      "orders@file:///m.malloy": {
         name: "orders",
         sourceID: "orders@file:///m.malloy",
         sourceEntityId: "e1",
         connectionName: "duckdb",
         refresh: null,
      },
      "daily@file:///m.malloy": {
         name: "daily",
         sourceID: "daily@file:///m.malloy",
         sourceEntityId: "e2",
         connectionName: "duckdb",
         refresh: "incremental",
      },
   },
} as unknown as BuildPlan;
const STALE_INSTRUCTION = INSTRUCTION;
const STALE_DAILY = {
   sourceEntityId: "e2",
   physicalTableName: "daily_t",
   realization: "COPY",
};
const STALE_LEDGER = (over: Record<string, unknown>) => ({
   sourceEntityId: "e2",
   addressScheme: "publisher-stored/1",
   connectionName: "duckdb",
   physicalTableName: "daily_t",
   ...over,
});

describe("a malformed create body", () => {
   const cases: [string, Record<string, unknown>][] = [
      ["forceRefresh not a boolean", { forceRefresh: "yes" }],
      ["reseed not a boolean", { reseed: 1 }],
      ["sourceNames not strings", { sourceNames: [1] }],
      ["runContext not an object", { runContext: "x" }],
      ["buildInstructions not an object", { buildInstructions: "x" }],
      [
         "an instruction that is not an object",
         { buildInstructions: { sources: ["x"] } },
      ],
      [
         "an unusable physicalTableName",
         {
            buildInstructions: {
               sources: [{ ...INSTRUCTION, physicalTableName: "a..b" }],
            },
         },
      ],
      [
         "a ledger that is not an array",
         { buildInstructions: { sources: [INSTRUCTION], ledger: { a: 1 } } },
      ],
   ];
   for (const [label, body] of cases) {
      it(`answers ${label} 400 BUILD_INSTRUCTIONS_INVALID`, async () => {
         const refused = await refusalOfBody(body);
         expect(refused).toBeDefined();
         expect(answerOf(refused).json).toMatchObject({
            code: 400,
            reason: "BUILD_INSTRUCTIONS_INVALID",
         });
      });
   }
});

describe("instructions the build plan refuses", () => {
   const plan = {
      graphs: [],
      sources: {
         "orders@file:///m.malloy": {
            name: "orders",
            sourceID: "orders@file:///m.malloy",
            sourceEntityId: "e1",
            connectionName: "duckdb",
            refresh: null,
         },
         "daily@file:///m.malloy": {
            name: "daily",
            sourceID: "daily@file:///m.malloy",
            sourceEntityId: "e2",
            connectionName: "duckdb",
            refresh: "incremental",
         },
      },
   } as unknown as BuildPlan;
   const ledger = (over: Record<string, unknown>) => ({
      sourceEntityId: "e2",
      connectionName: "duckdb",
      physicalTableName: "daily_t",
      ...over,
   });
   const daily = {
      sourceEntityId: "e2",
      physicalTableName: "daily_t",
      realization: "COPY",
   };
   const cases: [
      string,
      BuildPlan | null,
      Record<string, unknown>[],
      Record<string, unknown>[] | undefined,
      RegExp,
   ][] = [
      ["no persist sources", null, [INSTRUCTION], undefined, /no persist/],
      [
         "an unknown sourceEntityId",
         plan,
         [{ ...INSTRUCTION, sourceEntityId: "nope" }],
         undefined,
         /unknown sourceEntityId/,
      ],
      [
         "realization=SNAPSHOT",
         plan,
         [{ ...INSTRUCTION, realization: "SNAPSHOT" }],
         undefined,
         /SNAPSHOT/,
      ],
      [
         "a duplicated ledger entry",
         plan,
         [daily],
         [ledger({}), ledger({})],
         /more than once/,
      ],
   ];
   for (const [label, p, instructions, entries, message] of cases) {
      it(`answers ${label} 400 BUILD_INSTRUCTIONS_INVALID, naming the case`, () => {
         let refused: unknown;
         try {
            validateInstructions(
               p,
               instructions as never,
               entries as never,
               false,
            );
         } catch (error) {
            refused = error;
         }
         expect((refused as Error).message).toMatch(message);
         expect(answerOf(refused).json).toMatchObject({
            code: 400,
            reason: "BUILD_INSTRUCTIONS_INVALID",
         });
      });
   }
});

describe("a stale ledger entry is dropped, never a 400", () => {
   const stale: [
      string,
      Record<string, unknown>[],
      Record<string, unknown>,
      RegExp,
      boolean,
   ][] = [
      [
         "an entry for a table the run does not build",
         [STALE_DAILY],
         STALE_LEDGER({ physicalTableName: "other_t" }),
         /do not build/,
         false,
      ],
      [
         "an entry for a source that is not incremental",
         [STALE_INSTRUCTION],
         STALE_LEDGER({ sourceEntityId: "e1", physicalTableName: "t1" }),
         /refresh="incremental"/,
         false,
      ],
      [
         "an entry measured under another definition, whose source seeds",
         [STALE_DAILY],
         STALE_LEDGER({ sourceEntityId: "e-old" }),
         /different definition/,
         true,
      ],
   ];
   for (const [label, instructions, entry, defect, reseeds] of stale) {
      it(`drops ${label}, and keeps the rest`, () => {
         const sound = STALE_LEDGER({});
         const validated = validateInstructions(
            STALE_PLAN,
            [...instructions, STALE_DAILY] as never,
            (entry.physicalTableName === sound.physicalTableName
               ? [entry]
               : [entry, sound]) as never,
            false,
         );
         expect(validated.stale).toHaveLength(1);
         expect(validated.stale[0].entry).toBe(entry as never);
         expect(validated.stale[0].defect).toMatch(defect);
         expect(validated.stale[0].reseeds !== undefined).toBe(reseeds);
         expect(validated.ledger).not.toContain(entry as never);
      });
   }

   it("reports why a source seeds: lineage_changed for a moved definition, table_renamed for its entry naming another table", () => {
      const moved = validateInstructions(
         STALE_PLAN,
         [STALE_DAILY] as never,
         [STALE_LEDGER({ sourceEntityId: "e-old" })] as never,
         false,
      );
      expect(moved.stale[0].reseeds).toEqual({
         physicalTableName: "daily_t",
         connectionName: "duckdb",
         reasonCode: "lineage_changed",
      });
      // One a 0.27 run recorded (no addressScheme): the flip's one reseed.
      const before = validateInstructions(
         STALE_PLAN,
         [STALE_DAILY] as never,
         [
            STALE_LEDGER({ sourceEntityId: "e-old", addressScheme: undefined }),
         ] as never,
         false,
      );
      expect(before.stale[0].reseeds).toEqual({
         physicalTableName: "daily_t",
         connectionName: "duckdb",
         reasonCode: "address_scheme_changed",
      });
      // The same definition's entry, for the table it built before.
      const renamed = validateInstructions(
         STALE_PLAN,
         [STALE_DAILY] as never,
         [STALE_LEDGER({ physicalTableName: "daily_old" })] as never,
         false,
      );
      expect(renamed.stale[0].reseeds).toEqual({
         physicalTableName: "daily_t",
         connectionName: "duckdb",
         reasonCode: "table_renamed",
      });
      expect(renamed.ledger).toEqual([]);
   });

   it("still answers a table named twice 400, a request error", () => {
      expect(() =>
         validateInstructions(
            STALE_PLAN,
            [STALE_DAILY] as never,
            [STALE_LEDGER({}), STALE_LEDGER({})] as never,
            false,
         ),
      ).toThrow(/more than once/);
   });
});

describe("a stored table names no storage destination", () => {
   const plan = {
      graphs: [],
      sources: {
         "orders@file:///m.malloy": {
            name: "orders",
            sourceID: "orders@file:///m.malloy",
            sourceEntityId: "e1",
            connectionName: "duckdb",
            refresh: null,
         },
         "orders_x@file:///m.malloy": {
            name: "orders_x",
            sourceID: "orders_x@file:///m.malloy",
            sourceEntityId: "e3",
            connectionName: "duckdb",
            refresh: null,
            extract: { target: "lake.orders_x" },
         },
      },
   } as unknown as BuildPlan;

   function refusalOf(
      instructions: Record<string, unknown>[],
      ledger?: Record<string, unknown>[],
   ): unknown {
      try {
         validateInstructions(plan, instructions as never, ledger as never);
      } catch (error) {
         return error;
      }
      return undefined;
   }

   it("refuses a non-extract instruction's destination 400 BUILD_INSTRUCTIONS_INVALID", () => {
      const refused = refusalOf([
         {
            ...INSTRUCTION,
            sourceID: "orders@file:///m.malloy",
            destination: "lake",
         },
      ]);
      expect((refused as Error).message).toBe(
         "Instruction for 'orders@file:///m.malloy' names destination 'lake': " +
            "BuildInstruction.destination is retired for a stored table, " +
            "which builds only in its source's own connection. Omit " +
            "destination; a storage destination holds only extracts.",
      );
      expect(answerOf(refused).json).toMatchObject({
         code: 400,
         reason: "BUILD_INSTRUCTIONS_INVALID",
      });
   });

   it("names the content address when the instruction carries no sourceID", () => {
      const refused = refusalOf([{ ...INSTRUCTION, destination: "lake" }]);
      expect((refused as Error).message).toBe(
         "Instruction for 'e1' names destination 'lake': " +
            "BuildInstruction.destination is retired for a stored table, " +
            "which builds only in its source's own connection. Omit " +
            "destination; a storage destination holds only extracts.",
      );
   });

   it("still accepts an extract instruction that names its destination", () => {
      expect(
         refusalOf([
            {
               sourceEntityId: "e3",
               sourceID: "orders_x@file:///m.malloy",
               physicalTableName: "orders_x_g1",
               realization: "COPY",
               destination: "lake",
            },
         ]),
      ).toBeUndefined();
   });

   it("refuses a ledger entry's storageDestinationName 400 BUILD_INSTRUCTIONS_INVALID", () => {
      const refused = refusalOf(
         [INSTRUCTION],
         [
            {
               sourceEntityId: "e1",
               connectionName: "duckdb",
               physicalTableName: "t1",
               storageDestinationName: "lake",
            },
         ],
      );
      expect((refused as Error).message).toBe(
         "Ledger entry for table 't1' names storageDestinationName 'lake', " +
            "which is retired: a stored table builds only in its source's " +
            "own connection.",
      );
      expect(answerOf(refused).json).toMatchObject({
         code: 400,
         reason: "BUILD_INSTRUCTIONS_INVALID",
      });
   });
});
