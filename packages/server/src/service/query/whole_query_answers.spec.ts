// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   PackageManifestUnavailableError,
   SourceRefusedError,
   StoredTableUnavailableError,
} from "../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { logger } from "../../logger";
import { unrecordedAudit } from "../governance/access_record";
import { finishFinding } from "../inputs/binding_check";
import { EMBEDS_ALIKE } from "../inputs/embedded_texts";
import type { InputVerdict } from "../inputs/refusal";
import { LOST_DETAIL } from "../materialization/domain/leg_decline";
import { inputKey } from "../model/ir/column_reads";

const FILES = {
   "base.malloy": `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h
source: plain is raw extend { where: id < 100; primary_key: id; measure: n is count() }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is raw extend { primary_key: id; measure: n is count() }
source: both is raw extend { join_one: plain with id, strict with id }
#(authorize) $role = 'one'
source: gated is both extend {}

source: sums is raw extend {
   #(rollup) grain=["category"] freshness.window=1h freshness.fallback=refuse
   measure: total is amount.sum()
}
source: views is raw extend {
   #(materialize) freshness.window=1h freshness.fallback=refuse
   view: by_cat is { group_by: category; aggregate: t is amount.sum() }
}
#(materialize) freshness.window=1h freshness.fallback=refuse
query: top_cat is raw -> { group_by: category; aggregate: m is amount.max() }
`,
};

const STATES = ["good", "absent", "expired", "lost"] as const;
type State = (typeof STATES)[number];

/** Each holds fewer rows than its source, so that an answer says where it is from. */
const TABLES: Record<string, string> = {
   plain: "SELECT * FROM raw LIMIT 1",
   strict: "SELECT * FROM raw LIMIT 2",
   sums__rollup__category__99d996f9:
      "SELECT 'rollup' AS category, 9::HUGEINT AS total__partial",
   views__by_cat__view: "SELECT 'view' AS category, 7::BIGINT AS t",
   top_cat__query: "SELECT 'query' AS category, 8::INT AS m",
};

let root: string;
let duckdb: DuckDBConnection;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "whole-query-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
});

afterEach(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const version = (files: Record<string, string> = FILES) =>
   makeVersion(
      { folder: path.join(root, "one"), directory: path.join(root, "saves") },
      files,
      duckdb,
   );

let builds = 0;

/** `made` with each table of `states` in its state. */
async function serve(
   made: Awaited<ReturnType<typeof version>>,
   states: Record<string, State>,
   fallback: "live" | "refuse" = "refuse",
   curated = false,
): Promise<ServedVersion> {
   const bound = Object.entries(states).filter(([, s]) => s !== "absent");
   const served = await servedVersion(
      made,
      Object.fromEntries(bound.map(([name]) => [name, TABLES[name]!])),
      {
         build: `build_${++builds}`,
         curated,
         entries: Object.fromEntries(
            bound.map(([name, state]) => [
               name,
               {
                  dataAsOf:
                     state === "expired"
                        ? "2020-01-01T00:00:00.000Z"
                        : new Date().toISOString(),
                  ...(name === "plain" ? {} : { freshnessFallback: fallback }),
               },
            ]),
         ),
      },
   );
   for (const [name, state] of bound) if (state === "lost") served.lose(name);
   return served;
}

/** What `query` is answered: from where and with which rows, or how it is refused. */
async function ask(
   served: ServedVersion,
   query: string,
   {
      how,
      role,
      refusedInput = false,
      file = "base.malloy",
   }: {
      how?: "compiling";
      role?: string;
      refusedInput?: boolean;
      file?: string;
   } = {},
) {
   const model = await served.model(file, how);
   if (refusedInput) model.setInputRefusals(() => RAW_IS_REFUSED);
   try {
      const { compactResult, servedFrom, path } = await model.runQuery(
         unrecordedAudit(),
         { query, ...(role && { givens: { role } }) },
      );
      const rows = JSON.stringify(compactResult, (_key, v) =>
         typeof v === "bigint" ? Number(v) : v,
      );
      // The path and the rows agree on what answered.
      expect(path?.servedBy?.kind === "live").toBe(!servedFrom);
      return {
         answer: `${servedFrom ?? "live"} ${rows}`,
         skipped: path?.considered.map(({ reason, detail }) => ({
            reason,
            detail,
         })),
      };
   } catch (error) {
      if (error instanceof StoredTableUnavailableError) {
         const source = /table of source (\S+)/.exec(error.message)?.[1];
         return { answer: `503 ${source}` };
      }
      if (error instanceof PackageManifestUnavailableError) {
         const source = /Source (\S+)/.exec(error.message)?.[1];
         return { answer: `503 manifest ${source}` };
      }
      if (error instanceof SourceRefusedError) {
         const { sourceName, finding } = error;
         return {
            answer: `409 ${sourceName} ${finding.code}`,
            why: error.message,
         };
      }
      return { answer: (error as Error).name };
   }
}

/** The verdict that nothing may read `raw`. */
const RAW_IS_REFUSED = new Map<string, InputVerdict>([
   [
      inputKey("duckdb", "raw"),
      {
         connectionName: "duckdb",
         handle: "raw",
         verdict: "refused",
         reason: "refused",
         findings: [
            finishFinding(
               {
                  scope: "source",
                  cause: "origin",
                  code: "load-table-missing",
                  severity: "error",
                  message: "missing",
                  why: "missing",
               },
               { environment: "env", package: "pkg" },
               new Date(),
            ),
         ],
         at: new Date().toISOString(),
      },
   ],
]);

/** Every way to read `strict` through another source: the file, and the query. */
const EXTENSIONS: readonly [string, string][] = [
   ["base.malloy", "run: filtered -> { aggregate: n }"],
   ["base.malloy", "run: fewer -> { aggregate: n }"],
   ["base.malloy", "run: joins_strict -> { aggregate: strict.n }"],
   ["base.malloy", "run: joins_fewer -> { aggregate: fewer.n }"],
   ["imp.malloy", "run: far -> { aggregate: n }"],
   ["imp.malloy", "run: farther -> { aggregate: n }"],
   ["imp.malloy", "run: narrowed -> { aggregate: n }"],
   ["imp.malloy", "run: joins_far -> { aggregate: far.n }"],
   ["imp.malloy", "run: strict extend { where: id > 0 } -> { aggregate: n }"],
];

const extending = (fallback: "live" | "refuse") => ({
   "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h freshness.fallback=${fallback}
source: strict is raw extend { measure: n is count() }
source: filtered is strict extend { where: id > 0 }
source: fewer is strict extend { except: amount }
source: joins_strict is raw extend { join_one: strict on id = strict.id }
source: joins_fewer is raw extend { join_one: fewer on id = fewer.id }
`,
   "imp.malloy": `##! experimental { access_modifiers }
import "base.malloy"
source: far is strict extend { where: id > 0 }
source: farther is far extend { dimension: twice is id * 2 }
source: narrowed is strict include { public: * }
source: joins_far is raw extend { join_one: far on id = far.id }
`,
});

const BOTH = "run: both -> { aggregate: p is plain.n, s is strict.n }";

describe("a query over several stored tables", () => {
   // By the states of `plain`, which may be answered live, and `strict`, which must not be.
   const ANSWERS: Record<State, Record<State, string>> = {
      good: {
         good: 'database [{"p":1,"s":2}]',
         absent: "409 strict load-table-unbuilt",
         expired: "409 strict load-table-expired",
         lost: "503 strict",
      },
      absent: {
         good: 'database [{"p":3,"s":2}]',
         absent: "409 strict load-table-unbuilt",
         expired: "409 strict load-table-expired",
         lost: "503 strict",
      },
      expired: {
         good: "503 plain",
         absent: "409 strict load-table-unbuilt",
         expired: "409 strict load-table-expired",
         lost: "503 strict",
      },
      lost: {
         good: "503 plain",
         absent: "409 strict load-table-unbuilt",
         expired: "409 strict load-table-expired",
         lost: "503 strict",
      },
   };
   it("is answered as a whole, and says from where, or is refused as a whole", async () => {
      const made = await version();
      const got: typeof ANSWERS = { ...ANSWERS };
      for (const plain of STATES) {
         got[plain] = { ...got[plain] };
         for (const strict of STATES) {
            const served = await serve(made, { plain, strict });
            got[plain][strict] = (await ask(served, BOTH)).answer;
            // A version with no saved models answers each table by itself.
            const mixes = ANSWERS[plain][strict] === "503 plain";
            expect((await ask(served, BOTH, { how: "compiling" })).answer).toBe(
               mixes ? 'database [{"p":3,"s":2}]' : ANSWERS[plain][strict],
            );
         }
      }
      expect(got).toEqual(ANSWERS);
   });

   it("may be answered live where no source of it must not be", async () => {
      const made = await version();
      for (const plain of STATES) {
         const served = await serve(made, { plain, strict: "good" });
         const alone = await ask(served, "run: plain -> { aggregate: n }");
         expect(alone.answer).toBe(
            plain === "good" ? 'database [{"n":1}]' : 'live [{"n":3}]',
         );
         if (plain === "lost") {
            expect(alone.skipped).toEqual([
               { reason: "STALE", detail: LOST_DETAIL },
            ]);
         }
         const strict = await ask(served, "run: strict -> { aggregate: n }");
         expect(strict.answer).toBe('database [{"n":2}]');
      }
   });

   it("is refused where its rollup, stored view or stored query must answer it, and does not", async () => {
      const made = await version();
      // The caller is told of a source, never of a generated name; a stored
      // query has none.
      for (const [query, table, rows, source] of [
         [
            "run: sums -> { group_by: category; aggregate: total }",
            "sums__rollup__category__99d996f9",
            '[{"category":"rollup","total":9}]',
            "sums",
         ],
         [
            "run: views -> by_cat",
            "views__by_cat__view",
            '[{"category":"view","t":7}]',
            "views",
         ],
         [
            "run: top_cat",
            "top_cat__query",
            '[{"category":"query","m":8}]',
            undefined,
         ],
      ] as const) {
         const got: Record<string, string> = {};
         for (const state of STATES) {
            const served = await serve(made, { [table]: state });
            got[state] = (await ask(served, query)).answer;
         }
         expect(got).toEqual({
            good: `database ${rows}`,
            absent: `409 ${source} load-table-unbuilt`,
            expired: `409 ${source} load-table-expired`,
            lost: `503 ${source}`,
         });
      }
   });

   it("is refused where a rollup, a view or a query that must answer it has no address", async () => {
      const made = await version({
         "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is raw -> { select: * } extend {
   #(rollup) grain=["category"]
   measure: total is amount.sum()
}
source: own is raw extend {
   #(rollup) grain=["category"] freshness.window=1h freshness.fallback=refuse
   measure: total is amount.sum()
   #(materialize) freshness.window=1h freshness.fallback=refuse
   view: by_cat is { group_by: category; aggregate: t is amount.sum() }
}
#(materialize) freshness.window=1h freshness.fallback=refuse
query: top_cat is raw -> { group_by: category; aggregate: m is amount.max() }
`,
      });
      const { storedTables } = made;
      const isResult = (id: string) =>
         storedTables.plan.plan!.sources![id]?.name !== "strict";
      const unaddressed = {
         ...made,
         storedTables: {
            ...storedTables,
            tables: Object.fromEntries(
               Object.entries(storedTables.tables).map(([id, table]) => [
                  id,
                  isResult(id)
                     ? { ...table, address: undefined as never }
                     : table,
               ]),
            ),
         },
      };
      const total = "{ group_by: category; aggregate: total }";
      const served = await serve(unaddressed, { strict: "good" });
      for (const query of [
         `run: own -> ${total}`,
         "run: own -> by_cat",
         "run: top_cat",
      ]) {
         const { answer } = await ask(served, query);
         expect([query, answer]).toEqual([
            query,
            expect.stringMatching(/^409 \S+ load-table-unbuilt$/),
         ]);
      }
      // One that follows its base has nothing of its own to refuse for: the base's table answers.
      const ofBase: Record<string, string> = {};
      for (const state of STATES) {
         const at = await serve(unaddressed, { strict: state });
         ofBase[state] = (await ask(at, `run: strict -> ${total}`)).answer;
      }
      expect(ofBase).toEqual({
         good: 'database [{"category":"a","total":3}]',
         absent: "409 strict load-table-unbuilt",
         expired: "409 strict load-table-expired",
         lost: "503 strict",
      });
   });

   it("waits for a manifest that could not be read, unless every source may answer live", async () => {
      const made = await version();
      const served = await servedVersion(made, {}, { manifestUnread: true });
      const ANSWERED: Record<string, string> = {
         "run: plain -> { aggregate: n }": 'live [{"n":3}]',
         "run: raw -> { aggregate: c is count() }": 'live [{"c":3}]',
         "run: strict -> { aggregate: n }": "503 manifest strict",
         [BOTH]: "503 manifest strict",
         "run: sums -> { group_by: category; aggregate: total }":
            "503 manifest sums",
         "run: views -> by_cat": "503 manifest views",
         "run: top_cat": "503 manifest undefined",
      };
      for (const how of [undefined, "compiling"] as const) {
         const got: Record<string, string> = {};
         for (const query of Object.keys(ANSWERED)) {
            got[query] = (await ask(served, query, { how })).answer;
         }
         expect(got).toEqual(ANSWERED);
      }
      const gated = "run: gated -> { aggregate: s is strict.n }";
      expect((await ask(served, gated, { role: "two" })).answer).toBe(
         "AccessDeniedError",
      );
      // A refusal that no manifest repairs comes first.
      expect(
         (await ask(served, gated, { role: "one", refusedInput: true })).answer,
      ).toBe("409 gated load-table-missing");
   });

   it("names the source that was queried where the table's own is not listed", async () => {
      const made = await version({
         ...FILES,
         "index.malloy": `import "base.malloy"
source: shown is raw extend { join_one: strict with id }
export { shown }
`,
      });
      const query = "run: shown -> { aggregate: s is strict.n }";
      const unread = await servedVersion(
         made,
         {},
         { manifestUnread: true, curated: true },
      );
      const got: string[] = [];
      for (const served of [
         await serve(made, { strict: "absent" }, "refuse", true),
         await serve(made, { strict: "expired" }, "refuse", true),
         await serve(made, { strict: "lost" }, "refuse", true),
         unread,
      ]) {
         got.push((await ask(served, query, { file: "index.malloy" })).answer);
      }
      expect(got).toEqual([
         "409 shown load-table-unbuilt",
         "409 shown load-table-expired",
         "503 shown",
         "503 manifest shown",
      ]);
   });

   it("tells a denied caller of no table, and of a refused input before it", async () => {
      const served = await serve(await version(), {
         plain: "lost",
         strict: "good",
      });
      const query = "run: gated -> { aggregate: p is plain.n, s is strict.n }";
      const ofRole = async (role: string, refusedInput: boolean) =>
         (await ask(served, query, { role, refusedInput })).answer;
      expect(await ofRole("two", false)).toBe("AccessDeniedError");
      expect(await ofRole("two", true)).toBe("AccessDeniedError");
      expect(await ofRole("one", false)).toBe("503 plain");
      expect(await ofRole("one", true)).toBe("409 gated load-table-missing");
   });

   it("is refused through whatever extends or joins the source, in any file, or written by the query", async () => {
      for (const fallback of ["refuse", "live"] as const) {
         const made = await version(extending(fallback));
         for (const state of STATES) {
            const served = await serve(made, { strict: state }, fallback);
            const ANSWER = {
               good: undefined,
               absent: "409 strict load-table-unbuilt",
               expired: "409 strict load-table-expired",
               lost: "503 strict",
            }[state];
            for (const [file, query] of EXTENSIONS) {
               for (const how of [undefined, "compiling"] as const) {
                  const { answer } = await ask(served, query, { file, how });
                  const at = { fallback, state, file, query, how };
                  const from = answer.split(" ")[0];
                  if (fallback === "refuse" && ANSWER) {
                     expect({ ...at, answer }).toEqual({
                        ...at,
                        answer: ANSWER,
                     });
                  } else {
                     expect({ ...at, from }).toEqual({
                        ...at,
                        from: state === "good" ? "database" : "live",
                     });
                  }
               }
            }
            const raw = await ask(
               served,
               "run: raw -> { aggregate: c is count() }",
            );
            expect(raw.answer).toBe('live [{"c":3}]');
         }
      }
   }, 120_000);

   it("is answered live where it writes an extension that a good table cannot answer", async () => {
      const made = await version(extending("refuse"));
      const own = (body: string) =>
         `source: mine is strict extend { ${body} }\nrun: mine -> { aggregate: n }`;
      const got: Record<string, string[]> = {};
      for (const state of ["good", "expired"] as const) {
         const served = await serve(made, { strict: state });
         got[state] = [];
         for (const body of ["where: id > 0", "except: amount"]) {
            got[state].push((await ask(served, own(body))).answer);
         }
      }
      expect(got).toEqual({
         good: Array(2).fill('live [{"n":3}]'),
         expired: Array(2).fill("409 strict load-table-expired"),
      });
   });

   it("is refused for good, with the reason, where the text over a table does not compile", async () => {
      const made = await version({
         "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h
source: plain is raw extend { where: id < 100; primary_key: id; measure: n is count() }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is raw -> { select: * } extend { primary_key: id; measure: n is count() }
source: embeds is duckdb.sql("""SELECT count(*)::INT AS c FROM %{ strict } AS o""")
source: both is raw extend { join_one: plain with id, strict with id }
`,
         "imp.malloy": `import "base.malloy"
source: far is strict extend { where: id > 0 }
`,
      });
      const served = await serve(made, { plain: "good", strict: "good" });
      for (const query of ["run: strict -> { aggregate: n }", BOTH]) {
         const { answer, why } = await ask(served, query);
         expect(answer).toBe("409 strict load-table-withdrawn");
         expect(why).toContain("(sql_embed_bare)");
         expect(why).toContain("Neither a retry nor a rebuild");
      }
      const plain = await ask(served, "run: plain -> { aggregate: n }");
      expect(plain.answer).toBe('database [{"n":1}]');
      const far = await ask(served, "run: far -> { aggregate: n }", {
         file: "imp.malloy",
      });
      expect(far.answer).toBe("409 strict load-table-withdrawn");
   });

   it("says why no source of a file reads its table where two texts cannot be told apart", async () => {
      const made = await version({
         "base.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window=1h
source: plain is raw extend {
   where: id < 100
   dimension: next is id + 1, loud is upper(category)
   measure: n is count()
}
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is raw extend { measure: n is count() }
source: numbers is duckdb.sql("""SELECT * FROM %{ plain -> { select: v is next } } AS t""")
source: texts is duckdb.sql("""SELECT * FROM %{ plain -> { select: v is loud } } AS t""")
`,
      });
      TABLES.plain = "SELECT *, id + 1 AS next, 'A' AS loud FROM raw LIMIT 1";
      const warned = spyOn(logger, "warn");
      try {
         const served = await serve(made, { plain: "good", strict: "good" });
         warned.mockClear();
         const model = await served.model("base.malloy");
         const { answer, skipped } = await ask(
            { ...served, model: async () => model },
            "run: plain -> { aggregate: n }",
         );
         expect(answer).toBe('live [{"n":3}]');
         expect(skipped).toMatchObject([
            {
               reason: "SERVED_COPY",
               detail: `no source of the file reads its table: ${EMBEDS_ALIKE}`,
            },
         ]);
         const strict = await ask(
            { ...served, model: async () => model },
            "run: strict -> { aggregate: n }",
         );
         expect(strict).toMatchObject({
            answer: "409 strict load-table-withdrawn",
            why: expect.stringContaining("(compile_failed)"),
         });
         expect(
            warned.mock.calls.map((call) => (call as unknown[])[1]),
         ).toEqual([
            expect.objectContaining({
               modelPath: "base.malloy",
               reason: EMBEDS_ALIKE,
            }),
         ]);
      } finally {
         warned.mockRestore();
         TABLES.plain = "SELECT * FROM raw LIMIT 1";
      }
   });
});
