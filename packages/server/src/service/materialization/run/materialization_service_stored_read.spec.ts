// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checks an extract over stored tables' routed read must pass before it
 * is built from it (materialization_service.ts, `storedAnswerProblem`): one
 * that leaves a stored upstream unread would read the origin in its place. And
 * what its query is routed over (`storedReadFor`): each table with its age.
 */

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "../domain/extract_generation";
import { storedAnswerProblem, storedReadFor } from "./materialization_service";

const upstream = (sourceEntityId: string, origin: string, label: string) => ({
   sourceEntityId,
   sourceID: `${sourceEntityId}@m.malloy`,
   origin,
   label,
});

const planned = (
   storedUpstreams: (ReturnType<typeof upstream> & { nested?: true })[],
): Pick<PlannedExtract, "storedUpstreams" | "originConnection" | "columns"> =>
   ({
      storedUpstreams,
      originConnection: "pg",
      columns: [{ name: "id" }, { name: "total" }],
   }) as unknown as Pick<
      PlannedExtract,
      "storedUpstreams" | "originConnection" | "columns"
   >;

const answer = (reads: string[], over: Record<string, unknown> = {}) => ({
   connectionName: "pg",
   columns: ["id", "total"],
   reads: new Set(reads),
   ...over,
});

describe("an extract's stored read, checked before it is built from", () => {
   it("refuses a read that leaves a stored upstream unread", () => {
      const p = planned([
         upstream("m_addr", "materialize", "m"),
         upstream("v_addr", "view", "v.by_id"),
      ]);
      expect(storedAnswerProblem(p, answer(["m_addr", "v_addr"]))).toBe(
         undefined,
      );
      expect(storedAnswerProblem(p, answer(["m_addr"]))).toContain(
         "does not read v.by_id's table, so it would read the origin's raw rows in its place",
      );
   });

   it("takes a table built on another stored one, in place of both", () => {
      const p = planned([
         { ...upstream("m_addr", "materialize", "m"), nested: true },
         upstream("n_addr", "materialize", "n"),
      ]);
      expect(storedAnswerProblem(p, answer(["n_addr"]))).toBe(undefined);
      expect(storedAnswerProblem(p, answer(["m_addr"]))).toContain(
         "does not read n's table",
      );
   });

   it("takes any one rollup of a base, and refuses a read of none", () => {
      const p = planned([
         upstream("r1", "rollup", "the rollups of r"),
         upstream("r2", "rollup", "the rollups of r"),
      ]);
      expect(storedAnswerProblem(p, answer(["r2"]))).toBe(undefined);
      expect(storedAnswerProblem(p, answer([]))).toContain(
         "does not read the rollups of r's table",
      );
   });

   it("refuses a read on another connection, or of other columns", () => {
      const p = planned([upstream("m_addr", "materialize", "m")]);
      expect(
         storedAnswerProblem(p, answer(["m_addr"], { connectionName: "dw" })),
      ).toContain("runs on dw, not its origin pg");
      expect(
         storedAnswerProblem(p, answer(["m_addr"], { columns: ["id"] })),
      ).toContain("answers the columns id, where it holds id, total");
   });
});

describe("the tables an extract's query is routed over", () => {
   it("each have their age, one that this run built as old as the run", async () => {
      const startedAt = Date.parse("2026-01-02T00:00:00.000Z");
      const keptAsOf = "2026-01-01T00:00:00.000Z";
      const table = (name: string) => ({
         physicalTableName: name,
         generation: 1,
      });
      const ages: Record<string, string | undefined> = {};
      const read = await storedReadFor(
         {
            planned: planned([
               upstream("new", "materialize", "n"),
               upstream("kept", "materialize", "k"),
            ]),
         } as never,
         { startedAt, orchestrated: false },
         {
            pkg: {
               getBuildPlan: () => null,
               storedReadOf: async (
                  _planned: unknown,
                  entries: Record<string, { dataAsOf?: string }>,
               ) => {
                  for (const [id, e] of Object.entries(entries)) {
                     ages[id] = e.dataAsOf;
                  }
                  return answer(["new", "kept"], { sql: "SELECT 1" });
               },
            },
         } as never,
         { carried: { kept: {} } } as never,
         {
            entries: {
               new: table("t_new"),
               kept: { ...table("t_kept"), dataAsOf: keptAsOf },
            },
         } as never,
      );
      const expected = { new: "2026-01-02T00:00:00.000Z", kept: keptAsOf };
      expect(ages).toEqual(expected);
      expect(
         Object.fromEntries(
            read.upstreams.map((u) => [u.sourceEntityId, u.dataAsOf]),
         ),
      ).toEqual(expected);
   });
});
