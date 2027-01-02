// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `freshness.fallback="refuse"` holds for a source, a persisted view and a named
// query whose table can never be built as the model is written: 409
// SOURCE_REFUSED with load-table-unbuilt, never a live answer
// (docs/freshness.md, 2.1). A source that refines a stored one is answered from
// that one's table, or refused as that table is. Under `live`, and for a source
// that declares nothing, nothing changes.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   internalErrorToHttpError,
   SourceRefusedError,
   StoredTableUnavailableError,
} from "../../errors";
import { logger } from "../../logger";
import { classifyToolError } from "../../mcp/handler_utils";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import {
   type AccessRecord,
   unrecordedAudit,
   withAccessRecord,
} from "../governance/access_record";

type Fallback = "refuse" | "live";

/**
 * `strict` and `lenient` are stored, and `lenient` may always answer live. The
 * others that declare a table can have none: their result reads a given, or a
 * row filter stands on what they read. `refined` and `over_lenient` have none of
 * their own either, and each refines a stored source.
 */
const files = (fallback: Fallback) => {
   const keys = `freshness.window=1h freshness.fallback=${fallback}`;
   return {
      "base.malloy": `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw")
#(materialize) ${keys}
source: strict is raw extend { primary_key: id; measure: n is count() }
#(materialize) ${keys}
source: refined is strict extend { where: category = $role }
#(materialize) freshness.window=1h
source: lenient is raw extend { primary_key: id; measure: n is count(); where: amount > 0 }
#(materialize) ${keys}
source: over_lenient is lenient extend { where: category = $role }
#(materialize) ${keys}
source: by_role is raw -> { where: category = $role; group_by: category; aggregate: n is count() }
source: views is raw extend {
   measure: n is count()
   #(materialize) ${keys}
   view: mine is { where: category = $role; group_by: category; aggregate: t is amount.sum() }
}
#(access_filter) category = $role
source: filtered is raw extend {
   #(materialize) ${keys}
   view: by_cat is { group_by: category; aggregate: t is amount.sum() }
}
#(materialize) ${keys}
query: mine_q is raw -> { where: category = $role; group_by: category; aggregate: m is amount.max() }
#(materialize) ${keys}
query: over_filtered is filtered -> { group_by: category; aggregate: m is amount.max() }
source: plain is raw extend { measure: n is count() }
`,
   };
};

/** What can have no table, the query that calls it, and why it has none. */
const NEVER_BUILT = [
   {
      kind: "a source",
      query: "run: by_role -> { group_by: category, n }",
      names: "by_role",
      reason: "reads_given",
      live: '[{"category":"a","n":2}]',
   },
   {
      kind: "a view",
      query: "run: views -> mine",
      names: "views",
      reason: "reads_given",
      live: '[{"category":"a","t":3}]',
   },
   {
      kind: "a view of a source with a row filter",
      query: "run: filtered -> by_cat",
      names: "filtered",
      reason: "access_filter",
      live: '[{"category":"a","t":3}]',
   },
   {
      kind: "a named query",
      query: "run: mine_q",
      // A named query is not called on a source.
      names: undefined,
      reason: "reads_given",
      live: '[{"category":"a","m":2}]',
   },
   {
      kind: "a named query over a source with a row filter",
      query: "run: over_filtered",
      names: undefined,
      reason: "access_filter",
      live: '[{"category":"a","m":2}]',
   },
] as const;

const STATES = ["good", "absent", "expired", "lost"] as const;
type State = (typeof STATES)[number];

let root: string;
let duckdb: DuckDBConnection;
let info: Mock<typeof logger.info>;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-holds-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
   info = spyOn(logger, "info").mockImplementation(() => logger);
});

afterEach(async () => {
   info.mockRestore();
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

let builds = 0;

/** A version of `files(fallback)` with the tables of `strict` and `lenient` each in its state. */
async function serve(
   fallback: Fallback,
   strict: State = "good",
   lenient: State = strict,
): Promise<ServedVersion> {
   const made = await makeVersion(
      { folder: path.join(root, "one"), directory: path.join(root, "saves") },
      files(fallback),
      duckdb,
   );
   const states = { strict, lenient };
   const bound = (["strict", "lenient"] as const).filter(
      (name) => states[name] !== "absent",
   );
   const served = await servedVersion(
      made,
      // Fewer rows than `raw`, so that an answer says where it is from.
      Object.fromEntries(
         bound.map((name) => [name, "SELECT * FROM raw LIMIT 1"]),
      ),
      {
         build: `build_${++builds}`,
         entries: Object.fromEntries(
            bound.map((name) => [
               name,
               {
                  dataAsOf:
                     states[name] === "expired"
                        ? "2020-01-01T00:00:00.000Z"
                        : new Date().toISOString(),
                  freshnessFallback: name === "strict" ? fallback : "live",
               },
            ]),
         ),
      },
   );
   for (const name of bound) if (states[name] === "lost") served.lose(name);
   return served;
}

const HOW = [undefined, "compiling"] as const;

/** The rows and where they are from, or the error. */
async function ask(
   served: ServedVersion,
   query: string,
   how?: "compiling",
): Promise<string | Error> {
   const model = await served.model("base.malloy", how);
   try {
      const { compactResult, servedFrom } = await model.runQuery(
         unrecordedAudit(),
         { query, givens: { role: "a" } },
      );
      const rows = JSON.stringify(compactResult, (_key, v) =>
         typeof v === "bigint" ? Number(v) : v,
      );
      return `${servedFrom ?? "live"} ${rows}`;
   } catch (error) {
      return error as Error;
   }
}

/** `409 <source> <code>` or `503`, or the answer. */
async function answer(
   served: ServedVersion,
   query: string,
   how?: "compiling",
): Promise<string> {
   const got = await ask(served, query, how);
   if (got instanceof SourceRefusedError) {
      return `409 ${got.sourceName} ${got.finding.code}`;
   }
   if (got instanceof StoredTableUnavailableError) return "503";
   if (got instanceof Error) throw got;
   return got;
}

describe("a table that can never be built, declared refuse", () => {
   for (const { kind, query, names, reason } of NEVER_BUILT) {
      it(`refuses ${kind} (${reason}) with 409 SOURCE_REFUSED, load-table-unbuilt, and advises no retry, on REST and MCP`, async () => {
         for (const state of ["good", "absent"] as const) {
            const served = await serve("refuse", state);
            for (const how of HOW) {
               const error = await ask(served, query, how);
               expect(error).toBeInstanceOf(SourceRefusedError);
               const refused = error as SourceRefusedError;
               expect(refused.sourceName).toBe(names);
               expect(refused.finding.code).toBe("load-table-unbuilt");
               // The reason's code and its fixed sentence, and nothing of the model.
               expect(refused.finding.why).toStartWith(
                  `It never answers live (its freshness.fallback is refuse), and no build is planned for it (${reason}): `,
               );
               expect(refused.finding.why).toContain(
                  "This does not clear by itself.",
               );
               expect(refused.finding.why).not.toContain("role");

               const { status, json } = internalErrorToHttpError(refused, {
                  log: false,
               });
               expect(status).toBe(409);
               expect(json).toMatchObject({
                  code: 409,
                  reason: "SOURCE_REFUSED",
                  retry: "none",
                  finding: { code: "load-table-unbuilt" },
               });
               const tool = classifyToolError("executeQuery", "e/p/m", refused);
               expect(tool).toMatchObject({
                  reason: "SOURCE_REFUSED",
                  retry: "none",
               });
               expect(tool.suggestions?.join(" ")).toContain(
                  'freshness.fallback="live"',
               );
            }
         }
      });

      it(`answers ${kind} live under live, as before`, async () => {
         const served = await serve("live", "absent");
         for (const how of HOW) {
            expect(await answer(served, query, how)).toBe(
               `live ${NEVER_BUILT.find((c) => c.query === query)!.live}`,
            );
         }
      });
   }

   it("refuses only the call that the view or the query covers", async () => {
      const served = await serve("refuse");
      for (const how of HOW) {
         expect(
            await answer(served, "run: views -> { aggregate: n }", how),
         ).toBe('live [{"n":3}]');
         expect(
            await answer(
               served,
               "run: raw -> { where: category = $role; aggregate: m is amount.max() }",
               how,
            ),
         ).toBe('live [{"m":2}]');
      }
   });

   it("leaves a source that declares nothing as it was, whatever the others declare", async () => {
      for (const fallback of ["refuse", "live"] as const) {
         for (const state of STATES) {
            const served = await serve(fallback, state);
            for (const how of HOW) {
               expect(
                  await answer(served, "run: plain -> { aggregate: n }", how),
               ).toBe('live [{"n":3}]');
            }
         }
      }
   });
});

describe("a table that is planned and not built yet, declared refuse", () => {
   it("is refused with load-table-unbuilt until a build lands, and a retry is advised", async () => {
      const served = await serve("refuse", "absent");
      for (const how of HOW) {
         const error = await ask(
            served,
            "run: strict -> { aggregate: n }",
            how,
         );
         expect(error).toBeInstanceOf(SourceRefusedError);
         const refused = error as SourceRefusedError;
         expect(refused.finding.code).toBe("load-table-unbuilt");
         expect(refused.finding.why).toContain(
            "It answers once a build lands and passes its check.",
         );
         const { status, json } = internalErrorToHttpError(refused, {
            log: false,
         });
         expect(status).toBe(409);
         expect(json).toMatchObject({
            reason: "SOURCE_REFUSED",
            retry: "same_target",
         });
         expect(classifyToolError("executeQuery", "e/p/m", refused).retry).toBe(
            "same_target",
         );
      }
      const built = await serve("refuse", "good");
      expect(await answer(built, "run: strict -> { aggregate: n }")).toBe(
         'database [{"n":1}]',
      );
   });
});

describe("a source with no table of its own that refines a stored one, declared refuse", () => {
   const QUERY = "run: refined -> { aggregate: n }";
   // The table of `strict`, and what a query on `refined` gets.
   const ANSWERS: Record<State, string> = {
      good: 'database [{"n":1}]',
      absent: "409 refined load-table-unbuilt",
      expired: "409 refined load-table-expired",
      lost: "503",
   };
   for (const state of STATES) {
      it(`${state}: ${ANSWERS[state]}, and never live`, async () => {
         const served = await serve("refuse", state);
         for (const how of HOW) {
            expect(await answer(served, QUERY, how)).toBe(ANSWERS[state]);
         }
      });
   }

   it("is answered live under live while the table cannot answer", async () => {
      for (const state of ["absent", "expired", "lost"] as const) {
         const served = await serve("live", state);
         for (const how of HOW) {
            expect(await answer(served, QUERY, how)).toBe('live [{"n":2}]');
         }
      }
   });
});

describe("a refuse source with no table of its own that refines a stored source that may answer live", () => {
   const QUERY = "run: over_lenient -> { aggregate: n }";
   const ANSWERS: Record<State, string> = {
      good: 'database [{"n":1}]',
      absent: "409 over_lenient load-table-unbuilt",
      expired: "409 over_lenient load-table-expired",
      lost: "503",
   };
   for (const state of STATES) {
      it(`${state}: ${ANSWERS[state]}, and never live`, async () => {
         const served = await serve("refuse", "good", state);
         for (const how of HOW) {
            expect(await answer(served, QUERY, how)).toBe(ANSWERS[state]);
            // The stored source itself may answer live.
            if (state !== "good") {
               expect(
                  await answer(served, "run: lenient -> { aggregate: n }", how),
               ).toBe('live [{"n":3}]');
            }
         }
      });
   }

   it("is answered live under live while the table cannot answer", async () => {
      for (const state of ["absent", "expired", "lost"] as const) {
         const served = await serve("live", state);
         for (const how of HOW) {
            expect(await answer(served, QUERY, how)).toBe('live [{"n":2}]');
         }
      }
   });
});

describe("the access record of a query refused for a table that can never be built", () => {
   it("says error, 409 and source_refused, with the query's source and no path", async () => {
      const served = await serve("refuse");
      const model = await served.model("base.malloy");
      const refused = await withAccessRecord(
         {
            environment: "env",
            package: "pkg",
            modelPath: "base.malloy",
            adHoc: true,
            caller: "c",
         },
         undefined,
         (audit) =>
            model.runQuery(audit, {
               query: "run: by_role -> { group_by: category }",
               givens: { role: "a" },
            }),
      ).catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(SourceRefusedError);
      const records = (info.mock.calls as unknown[][])
         .filter(([message]) => message === "Access record")
         .map(([, record]) => record as AccessRecord);
      expect(records).toHaveLength(1);
      const [record] = records;
      expect(record).toMatchObject({
         event: "access",
         outcome: "error",
         status: 409,
         errorCode: "source_refused",
      });
      expect(record!.error).toContain("by_role");
      // Nothing answered: no table, and no live run.
      expect(record).not.toHaveProperty("servedFrom");
      expect(record).not.toHaveProperty("path");
      expect(record).not.toHaveProperty("rowCount");
   });
});
