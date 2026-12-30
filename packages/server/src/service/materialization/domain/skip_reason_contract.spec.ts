// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import {
   MAX_SKIP_MESSAGE,
   compactQueryPath,
} from "../../../mcp/query_provenance";
import { VERDICT_SKIP_REASONS } from "./leg_decline";

/**
 * Why a table was skipped is one closed list, said the same in both API
 * descriptions: `reason`, with `detail` for a person. A skipped candidate has
 * no second code.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../../../../..");

const REASONS = [
   "NOT_BUILT",
   "REFUSED",
   "UNREACHABLE",
   "CONNECTION_CANNOT_HOLD_TABLE",
   "MATERIALIZATION_OFF",
   "SERVED_COPY",
   "INCOMPATIBLE",
   "CONTRACT_MISSING",
   "OPTED_OUT",
   "MISSING_FIELD",
   "SHAPE_MISMATCH",
   "ROW_LEVEL_GATE",
   "GRAIN_TOO_COARSE",
   "TIME_ZONE",
   "COUNT_SEMANTICS",
   "COMPARISON_SEMANTICS",
   "STALE",
   "READ_FAILED",
] as const;

describe.each(["api-doc.yaml", "api-doc.v1.yaml"])("%s", (file) => {
   const text = readFileSync(resolve(REPO_ROOT, file), "utf8");
   const { schemas } = parse(text).components as {
      schemas: Record<
         string,
         { enum?: string[]; description?: string; properties?: object }
      >;
   };

   it("lists the skip reasons, and describes each", () => {
      expect(schemas.SkipReason.enum).toEqual([...REASONS]);
      for (const reason of REASONS) {
         expect(schemas.SkipReason.description).toContain(`\`${reason}\``);
      }
   });

   it("has every reason a serve verdict gives", () => {
      for (const reason of Object.values(VERDICT_SKIP_REASONS)) {
         expect(schemas.SkipReason.enum).toContain(reason);
      }
   });

   it("gives a skipped candidate no code beside its reason", () => {
      const candidate = schemas.QueryPathCandidate.properties;
      expect(candidate).toHaveProperty("reason");
      expect(candidate).toHaveProperty("detail");
      expect(candidate).not.toHaveProperty("code");
      expect(text).not.toContain("declineCode");
      expect(text).not.toMatch(/(?<![A-Z_])NOT_SERVED/);
      // The warning keeps the verdict's own word.
      expect(schemas.QueryPathWarning.properties).toHaveProperty("code");
   });
});

describe("MCP's firstSkip", () => {
   it.each(REASONS)("has a sentence of its own for %s", (reason) => {
      const { firstSkip } = compactQueryPath({
         query: {
            sourceName: "s",
            groupedBy: [],
            filteredBy: [],
            measures: [],
         },
         servedBy: { kind: "live" },
         considered: [{ kind: "materialized", outcome: "skipped", reason }],
         notConsidered: [],
      });
      expect(Object.keys(firstSkip ?? {})).toEqual(["reason", "message"]);
      expect(firstSkip?.message.length).toBeLessThan(MAX_SKIP_MESSAGE);
      expect(firstSkip?.message).not.toContain(
         "A materialized table could not answer",
      );
   });
});
