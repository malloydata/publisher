// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file that imports by name an extension of a stored source, as a curated
 * `index.malloy` does: it holds neither that source nor what is between, and a query
 * in it is answered from the source's table all the same (docs/freshness.md, 2.1).
 * The Postgres half is opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SourceRefusedError } from "../../errors";
import {
   type Database,
   makeVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { unrecordedAudit } from "../governance/access_record";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

type Fallback = "refuse" | "live";

const filesOn = (table: string, fallback: Fallback) => {
   const stored = `#(materialize) freshness.window=1h freshness.fallback=${fallback}`;
   return {
      "a.malloy": `source: raw is ${table} extend { primary_key: id }
${stored}
source: s is ${table} extend { primary_key: id; measure: n is count() }
${stored}
source: sq is ${table} -> { group_by: amount; aggregate: c is count() }
`,
      // Stored over a stored source: its own table answers, and `sq` is not read.
      "e.malloy": `import "a.malloy"
${stored}
source: eq is sq -> { group_by: amount; aggregate: m is c.sum() }
source: oeq is eq extend { dimension: k is 1 }
source: ooeq is oeq extend { dimension: k2 is 2 }
source: req is eq -> { group_by: m }
`,
      "eq.malloy": `import { eq } from "e.malloy"\n`,
      "oeq.malloy": `import { oeq } from "e.malloy"\n`,
      "ooeq.malloy": `import { ooeq } from "e.malloy"\n`,
      "req.malloy": `import { req } from "e.malloy"\n`,
      "b.malloy": `import "a.malloy"
source: x is s extend { where: id > 0 }
source: xd is s extend { dimension: half is id / 2 }
source: xq is sq extend { dimension: twice is c * 2 }
source: xi is raw extend { join_one: j is s extend { dimension: up is upper(category) } on id = j.id }
source: rows is sq -> { select: * }
source: per_half is xd -> { group_by: id, half }
query: q is s -> { aggregate: n }
`,
      "c.malloy": `import "b.malloy"
source: y is x extend { except: amount }
source: yq is xq extend { except: c }
source: yi is xi extend { except: amount }
source: yd is xd extend { except: amount }
source: z is yd extend { dimension: twice is id * 2 }
source: count_halves is per_half -> { aggregate: halves is count() }
source: y_rows is xd -> { group_by: id }
`,
      // Of the sources here, only `over_rows` is made from `sq`.
      "d.malloy": `import "b.malloy"
source: ys is x extend { except: amount }
source: over_rows is rows extend { dimension: twice is c * 2 }
`,
      "y.malloy": `import { y } from "c.malloy"\n`,
      "renamed.malloy": `import { mine is y } from "c.malloy"\n`,
      "yq.malloy": `import { yq } from "c.malloy"\n`,
      "yi.malloy": `import { yi } from "c.malloy"\n`,
      "alone.malloy": `import "a.malloy"
source: in_place is raw extend { join_one: j is s extend { dimension: up is upper(category) } on id = j.id }
`,
      "in_place.malloy": `import { in_place } from "alone.malloy"\n`,
      "z.malloy": `import { z } from "c.malloy"\nexport { z }\n`,
      "y_rows.malloy": `import { y_rows } from "c.malloy"\n`,
      "again.malloy": `import { z } from "z.malloy"
source: over is z extend { where: id < 9 }
`,
      "yi_and_s.malloy": `import { yi } from "c.malloy"\nimport { s } from "a.malloy"\n`,
      "in_place_and_s.malloy": `import { in_place } from "alone.malloy"\nimport { s } from "a.malloy"\n`,
      "over_rows.malloy": `import { over_rows } from "d.malloy"\n`,
      "over_rows_and_sq.malloy": `import { over_rows } from "d.malloy"\nimport { sq } from "a.malloy"\n`,
      // It has a model over the tables, for `ys`, that does not read the one of `sq`.
      "whole.malloy": `import "d.malloy"\n`,
      "whole_and_sq.malloy": `import "d.malloy"\nimport { sq } from "a.malloy"\n`,
      "count_halves.malloy": `import { count_halves } from "c.malloy"\n`,
      "count_halves_and_s.malloy": `import { count_halves } from "c.malloy"\nimport { s } from "a.malloy"\n`,
      "q_and_s.malloy": `import { q } from "b.malloy"\nimport { s } from "a.malloy"\n`,
      "q.malloy": `import { q } from "b.malloy"\n`,
      "q_and_x.malloy": `import { q, x } from "b.malloy"\n`,
   };
};

const QUERIES = {
   y: "run: y -> { aggregate: n }",
   renamed: "run: mine -> { aggregate: n }",
   yq: "run: yq -> { aggregate: rows_ is count() }",
   yi_and_s: "run: yi -> { aggregate: t is j.id.sum() }",
   in_place_and_s: "run: in_place -> { aggregate: t is j.id.sum() }",
   z: "run: z -> { aggregate: n }",
   y_rows: "run: y_rows -> { select: id }",
   again: "run: over -> { aggregate: n }",
   q_and_x: "run: q",
   q_and_s: "run: q",
   over_rows_and_sq: "run: over_rows -> { select: twice }",
   whole_and_sq: "run: over_rows -> { select: twice }",
   eq: "run: eq -> { group_by: amount, m }",
   oeq: "run: oeq -> { group_by: amount, m, k }",
   ooeq: "run: ooeq -> { group_by: amount, m, k2 }",
   req: "run: req -> { select: m }",
   count_halves_and_s: "run: count_halves -> { select: halves }",
};
/** In their files nothing leads to the table: each needs the stored source beside it. */
const ALONE = {
   q: "run: q",
   yi: "run: yi -> { aggregate: t is j.id.sum() }",
   in_place: "run: in_place -> { aggregate: t is j.id.sum() }",
   over_rows: "run: over_rows -> { select: twice }",
   whole: "run: over_rows -> { select: twice }",
   count_halves: "run: count_halves -> { select: halves }",
};

const TABLES = {
   s: "SELECT * FROM raw WHERE id < 3",
   sq: "SELECT amount, count(*) AS c FROM raw WHERE id < 3 GROUP BY 1",
   eq: "SELECT amount, count(*) AS m FROM raw WHERE id < 3 GROUP BY 1",
};

function readsThroughNamedImports(
   open: (
      root: string,
   ) => Promise<{ database: Database; close(): Promise<void> }>,
) {
   let root: string;
   let on: Awaited<ReturnType<typeof open>>;
   const made = {} as Record<Fallback, Awaited<ReturnType<typeof makeVersion>>>;

   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-named-"));
      on = await open(root);
      const { database } = on;
      await database.runSQL(
         "CREATE TABLE raw AS SELECT id::int AS id, category::varchar AS category, amount::int AS amount FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
      );
      const schema = database.dialectName === "postgres" ? "public." : "";
      for (const fallback of ["refuse", "live"] as const) {
         made[fallback] = await makeVersion(
            {
               folder: path.join(root, fallback, "files"),
               directory: path.join(root, fallback, "saves"),
            },
            filesOn(`${database.name}.table("${schema}raw")`, fallback),
            database,
         );
      }
   }, 200_000);

   afterAll(async () => {
      await on?.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** By file, where each query is answered from, or why it is not. */
   async function answers(
      fallback: Fallback,
      queries: Record<string, string>,
      tables: Partial<typeof TABLES>,
   ) {
      const served = await servedVersion(made[fallback], tables, {
         build: `${fallback}_${Object.keys(tables).length}`,
         entries: Object.fromEntries(
            Object.keys(tables).map((name) => [
               name,
               {
                  dataAsOf: new Date().toISOString(),
                  freshnessFallback: fallback,
               },
            ]),
         ),
      });
      const out: Record<string, string> = {};
      for (const [file, query] of Object.entries(queries)) {
         const model = await served.model(`${file}.malloy`);
         try {
            const { servedFrom } = await model.runQuery(unrecordedAudit(), {
               query,
            });
            out[file] = servedFrom ?? "live";
         } catch (error) {
            if (!(error instanceof SourceRefusedError)) throw error;
            out[file] = `${error.finding.code}: ${error.finding.why}`;
         }
      }
      return out;
   }
   const each = (answer: unknown, queries: object = QUERIES) =>
      Object.fromEntries(
         Object.keys(queries).map((file) => [file, answer as string]),
      );

   for (const fallback of ["refuse", "live"] as const) {
      it(`is answered from the table under ${fallback}`, async () => {
         expect(await answers(fallback, QUERIES, TABLES)).toEqual(
            each("database"),
         );
      }, 200_000);
   }

   it("is refused, or answered live, while there is no table", async () => {
      expect(await answers("refuse", QUERIES, {})).toEqual(
         each(expect.stringMatching(/^load-table-unbuilt: /)),
      );
      expect(await answers("live", QUERIES, {})).toEqual(each("live"));
   }, 200_000);

   it("says what to import where nothing in the file leads to the table", async () => {
      expect(await answers("refuse", ALONE, TABLES)).toEqual(
         each(
            expect.stringMatching(
               /^load-table-withdrawn: .*Import the stored source into this file too/,
            ),
            ALONE,
         ),
      );
      expect(await answers("live", ALONE, TABLES)).toEqual(each("live", ALONE));
   }, 200_000);
}

describe("an extension that is imported by name, on DuckDB", () => {
   readsThroughNamedImports(async (root) => {
      const database = new DuckDBConnection(
         "duckdb",
         path.join(root, "data.duckdb"),
      );
      return { database, close: () => database.close() };
   });
});

describe.skipIf(!POSTGRES_URL)(
   "an extension that is imported by name, on Postgres",
   () => {
      readsThroughNamedImports(async () => {
         const name = `refuse_named_${process.pid}_${Date.now()}`;
         const admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL!,
         });
         await admin.runSQL(`CREATE DATABASE ${name}`);
         const own = new URL(POSTGRES_URL!);
         own.pathname = `/${name}`;
         const database = new PostgresConnection({
            name: "pg",
            connectionString: own.toString(),
         });
         return {
            database,
            close: async () => {
               await database.close();
               await admin.runSQL(
                  `DROP DATABASE IF EXISTS ${name} WITH (FORCE)`,
               );
               await admin.close();
            },
         };
      });
   },
);
