// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checks an extract over stored tables' routed read must pass before it
 * is built from it (materialization_service.ts, `storedAnswerProblem`): one
 * that leaves a stored upstream unread would read the origin in its place.
 */

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "../domain/extract_generation";
import { storedAnswerProblem } from "./materialization_service";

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
