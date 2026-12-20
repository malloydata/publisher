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
import { AccessDeniedError, internalErrorToHttpError } from "../../errors";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../../test_helpers/temp_package";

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

usePackageLoadPool();

describe("a gate written in an importer against a renamed given", () => {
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

describe("an imported gate on a given the importer renames", () => {
   const GATED = `##! experimental.givens
given: G :: string
#(authorize) 'admin' = $G
source: s is ${ROWS} extend { measure: c is count() }
source: open is ${ROWS} extend { measure: c is count() }
`;

   it("loads the package, serves the other sources, and denies the gated source to every caller", async () => {
      const loaded = await loadTempPackage({
         "a.malloy": GATED,
         "m.malloy": `##! experimental.givens
import {s, open, H is G} from 'a.malloy'

source: mine is open extend {}
`,
      });
      try {
         const importer = loaded.pkg.getModel("m.malloy")!;
         expect(importer.getCompilationError()).toBeUndefined();
         expect(
            (loaded.pkg.getPackageMetadata().warnings ?? [])
               .filter((w) => w.code === "row-level-gate-unexpressible")
               .map((w) => [w.subject, w.model]),
         ).toEqual([["s", "m.malloy"]]);

         for (const query of [
            "run: open -> { aggregate: c }",
            "run: mine -> { aggregate: c }",
         ]) {
            const run = await importer.runQuery(unrecordedAudit(), { query });
            expect(count(run.result)).toBe(4);
         }
         for (const givens of [{ H: "admin" }, { H: "nobody" }, {}] as Record<
            string,
            string
         >[]) {
            await expect(
               importer.runQuery(unrecordedAudit(), {
                  query: "run: s -> { aggregate: c }",
                  givens,
               }),
            ).rejects.toBeInstanceOf(AccessDeniedError);
         }

         // The declaring file still enforces its own gate.
         const declaring = loaded.pkg.getModel("a.malloy")!;
         const admitted = await declaring.runQuery(unrecordedAudit(), {
            query: "run: s -> { aggregate: c }",
            givens: { G: "admin" },
         });
         expect(count(admitted.result)).toBe(4);
         await expect(
            declaring.runQuery(unrecordedAudit(), {
               query: "run: s -> { aggregate: c }",
               givens: { G: "nobody" },
            }),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      } finally {
         await loaded.cleanup();
      }
   });
});

describe("a gated source beside an imported gate whose given the importer renamed", () => {
   const GATED = `##! experimental.givens
given: G :: string
given: ORG :: number
#(authorize) 'admin' = $G
source: s is ${ROWS} extend { measure: c is count() }
source: plain is ${ROWS} extend { measure: c is count() }
`;
   const IMPORTER = `##! experimental.givens
import {s, plain, H is G, ORG} from 'a.malloy'
given: P :: number

#(access_filter) org_id = $ORG
source: t is plain extend { where: id > $P }
`;

   it("answers a missing non-gate given with its 400, a missing gate given with the opaque 403, and still drops the off-surface name", async () => {
      const loaded = await loadTempPackage({
         "a.malloy": GATED,
         "m.malloy": IMPORTER,
      });
      try {
         const model = loaded.pkg.getModel("m.malloy")!;
         expect(model.getCompilationError()).toBeUndefined();
         const run = (givens: Record<string, string | number>) =>
            model.runQuery(unrecordedAudit(), {
               query: "run: t -> { aggregate: c }",
               givens,
            });
         // `G` is off this model's surface (it is `H` here), so no caller can
         // bind it: leaving it out is not leaving out a gate's given, and the
         // caller hears the `where:` given it did leave out.
         const missingWhere = await run({ ORG: 2, H: "admin" }).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(missingWhere).toBeDefined();
         expect(missingWhere).not.toBeInstanceOf(AccessDeniedError);
         expect(internalErrorToHttpError(missingWhere as Error).status).toBe(
            400,
         );
         // The gate's own given left out is still the opaque 403.
         await expect(run({ P: 0 })).rejects.toBeInstanceOf(AccessDeniedError);
         // A caller that also sends `G` (meant for a.malloy) is not refused
         // an unknown given: the off-surface gate name is dropped.
         expect(count((await run({ ORG: 2, P: 0, G: "admin" })).result)).toBe(
            2,
         );
      } finally {
         await loaded.cleanup();
      }
   });
});

describe("a gate whose column reads another given through a dimension", () => {
   it("answers a caller who omits that given with the opaque 403, not Malloy's error naming it", async () => {
      const loaded = await loadTempPackage({
         "m.malloy": `##! experimental.givens
given: ORG :: number
given: OFFSET :: number

#(access_filter) scoped = $ORG
source: t is ${ROWS} extend {
   measure: c is count()
   dimension: scoped is org_id + $OFFSET
}
`,
      });
      try {
         const model = loaded.pkg.getModel("m.malloy")!;
         expect(model.getCompilationError()).toBeUndefined();
         const run = await model.runQuery(unrecordedAudit(), {
            query: "run: t -> { aggregate: c }",
            givens: { ORG: 3, OFFSET: 1 },
         });
         expect(count(run.result)).toBe(2);
         const omitted = await model
            .runQuery(unrecordedAudit(), {
               query: "run: t -> { aggregate: c }",
               givens: { ORG: 3 },
            })
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         expect(omitted).toBeInstanceOf(AccessDeniedError);
         expect(String((omitted as Error).message)).not.toContain("OFFSET");
      } finally {
         await loaded.cleanup();
      }
   });
});
