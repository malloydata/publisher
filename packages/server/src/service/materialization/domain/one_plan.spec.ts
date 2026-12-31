// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { listsAnyTable, plansAnyTable } from "./one_plan";

const EMPTY = { graphs: [], sources: {} };

describe("whether a package's one build plan holds any table", () => {
   it("is no for a plan with nothing in it", () => {
      expect(plansAnyTable(EMPTY)).toBe(false);
      expect(listsAnyTable(EMPTY)).toBe(false);
   });

   it("is yes for a source that is planned, refused or omitted, or a file that is", () => {
      for (const part of [
         { sources: { "s@m.malloy": {} } },
         { refusedSources: { "s@m.malloy": {} } },
         { omittedSources: [{}] },
         { omittedFiles: [{}] },
      ]) {
         const plan = { ...EMPTY, ...part } as never;
         expect(plansAnyTable(plan)).toBe(true);
         expect(listsAnyTable(plan)).toBe(true);
      }
   });

   it("is yes for a plan marked as leaving out the extracts, which lists none of them", () => {
      const marked = { ...EMPTY, extractsUnplanned: true as const };
      expect(plansAnyTable(marked)).toBe(true);
      expect(listsAnyTable(marked)).toBe(false);
   });
});
