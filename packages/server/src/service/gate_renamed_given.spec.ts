// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gate reads a given by the name callers send, which an importer can make
 * differ from the name the given was declared with (`import {s, H is G}`).
 * Each case loads a served package (`Package.create`) over DuckDB and runs
 * queries as callers who should and should not be admitted.
 */
import { describe, expect, it } from "bun:test";
import { unrecordedAudit } from "./access_record";
import { AccessDeniedError } from "../errors";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,1),(2,2),(3,2),(4,1)) as t(id, org_id)")`;

const DECLARING = `##! experimental.givens
given: P :: string
given: ORG :: number
source: plain is ${ROWS} extend { measure: c is count() }
`;

function count(result: unknown): number | undefined {
   const rows = (typeof result === "string" ? JSON.parse(result) : result) as {
      data?: {
         array_value?: Array<{
            record_value?: Array<{ number_value?: number }>;
         }>;
      };
   };
   return rows.data?.array_value?.[0]?.record_value?.[0]?.number_value;
}

describe("a gate written in an importer against a renamed given", () => {
   usePackageLoadPool();

   it("#(authorize) admits the caller whose renamed given matches, and denies the rest", async () => {
      const loaded = await loadTempPackage({
         "a.malloy": DECLARING,
         "m.malloy": `##! experimental.givens
import {plain, Q is P} from 'a.malloy'

#(authorize) 'admin' = $Q
source: t is plain extend {}
`,
      });
      try {
         const model = loaded.pkg.getModel("m.malloy")!;
         expect(model.getCompilationError()).toBeUndefined();
         const admitted = await model.runQuery(unrecordedAudit(), {
            query: "run: t -> { aggregate: c }",
            givens: { Q: "admin" },
         });
         expect(count(admitted.result)).toBe(4);
         await expect(
            model.runQuery(unrecordedAudit(), {
               query: "run: t -> { aggregate: c }",
               givens: { Q: "nobody" },
            }),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      } finally {
         await loaded.cleanup();
      }
   });

   it("a gate on a renamed given with a default is refused under the name callers send", async () => {
      await expect(
         loadTempPackage({
            "a.malloy": `##! experimental.givens
given: P :: string is "admin"
source: plain is ${ROWS} extend { measure: c is count() }
`,
            "m.malloy": `##! experimental.givens
import {plain, Q is P} from 'a.malloy'

#(authorize) 'admin' = $Q
source: t is plain extend {}
`,
         }),
      ).rejects.toThrow("references `$Q`, which is declared with a default");
   });

   it("#(access_filter) filters by the caller's renamed given", async () => {
      const loaded = await loadTempPackage({
         "a.malloy": DECLARING,
         "m.malloy": `##! experimental.givens
import {plain, O is ORG} from 'a.malloy'

#(access_filter) org_id = $O
source: t is plain extend {}
`,
      });
      try {
         const model = loaded.pkg.getModel("m.malloy")!;
         expect(model.getCompilationError()).toBeUndefined();
         const run = await model.runQuery(unrecordedAudit(), {
            query: "run: t -> { aggregate: c }",
            givens: { O: 2 },
         });
         expect(count(run.result)).toBe(2);
         await expect(
            model.runQuery(unrecordedAudit(), {
               query: "run: t -> { aggregate: c }",
            }),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      } finally {
         await loaded.cleanup();
      }
   });
});
