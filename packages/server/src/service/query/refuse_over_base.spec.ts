// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A `refuse` source that can have no table of its own is answered from the table
// of the stored source that it refines (docs/freshness.md, 2.1): with its own
// `where:`, columns, row filter and gate on top, for the values that the caller
// sends. A row or a column too many here is one that the caller may not see.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   AccessDeniedError,
   SourceRefusedError,
   StoredTableUnavailableError,
} from "../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { logger } from "../../logger";
import * as simulation from "../core/simulation";
import { unrecordedAudit } from "../governance/access_record";

const HEAD = `##! experimental { givens parameters }
given: role :: string
given: above :: number is 0
`;
const RAW = `source: raw is duckdb.table("raw") extend { primary_key: id }\n`;

/** What a refinement adds of its own, beside the reason that it has no table. */
const RULES = {
   "its where:": { notes: "", body: "where: category = $role" },
   "its where: and its except:": {
      notes: "",
      body: "where: category = $role; except: note",
   },
   "its row filter": {
      notes: "#(access_filter) category = $role\n",
      body: "where: amount > $above; except: note",
   },
   "its gate": {
      notes: "#(authorize) $role = 'a'\n",
      body: "where: amount > $above; except: note",
   },
   "its row filter and its gate": {
      notes: "#(authorize) $role = 'a'\n#(access_filter) category = $role\n",
      body: "where: amount > $above; except: note",
   },
};

/**
 * Ways to a refinement `r` of `s` that no plan makes a table for. None stands beside
 * another refused source, which can take an extension's table with it.
 */
const NO_TABLE = {
   "a parameter": {
      reason: "free_parameter",
      name: "r(least::number)",
      body: "where: amount > least",
      call: "r(least is 0)",
   },
   "a filter over a dimension that reads a given": {
      reason: "reads_given",
      name: "r",
      body: "dimension: is_over is amount > $above; where: is_over",
      call: "r",
   },
   "a stored field of a join with a row filter": {
      reason: "access_filter",
      name: "r",
      body: "join_one: gated on id = gated.id; dimension: its_category is gated.category",
      call: "r",
   },
};
const files = (
   text: string,
   { apart, fallback }: { apart: boolean; fallback: "refuse" | "live" },
): Record<string, string> => {
   const keys = `#(materialize) freshness.window=1h freshness.fallback=${fallback}`;
   const base = `${RAW}${keys}\nsource: s is raw extend { measure: n is count(), total is amount.sum() }\n`;
   const gated = `#(access_filter) category = $role\nsource: gated is duckdb.table("raw") extend {}\n`;
   const own = `${gated}${text.replace("KEYS", keys)}\n`;
   return apart
      ? { "a.malloy": base, "b.malloy": `${HEAD}import "a.malloy"\n${own}` }
      : { "b.malloy": `${HEAD}${base}${own}` };
};

const ROWS =
   "SELECT * FROM (VALUES (1, 'a', 1, 'x'), (2, 'a', 2, 'y'), (3, 'b', 4, 'z')) t(id, category, amount, note)";
/** What the table of `s` holds: not what `raw` does, so that no live answer passes. */
const STORED_ROWS = `SELECT id, category, amount + 100 AS amount, note || '!' AS note FROM (${ROWS})`;

let root: string;
let open: DuckDBConnection[];

beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-over-base-"));
   open = [];
});

afterEach(async () => {
   for (const db of open) await db.close();
   fs.rmSync(root, { recursive: true, force: true });
});

/** A version of `texts` over `rows`, and what its plan refuses, by name. */
async function version(
   texts: Record<string, string>,
   rows: string,
   /** More tables with the rows of `raw`. */
   also: readonly string[] = [],
) {
   const at = path.join(root, `v${open.length}`);
   fs.mkdirSync(at);
   const db = new DuckDBConnection("duckdb", path.join(at, "data.duckdb"));
   open.push(db);
   for (const name of ["raw", ...also]) {
      await db.runSQL(`CREATE TABLE ${name} AS ${rows}`);
   }
   const made = await makeVersion(
      { folder: path.join(at, "files"), directory: path.join(at, "saves") },
      texts,
      db,
   );
   expect(made.version.files.map(({ state }) => state)).toEqual(
      Object.keys(texts).map(() => "saved"),
   );
   const refused = Object.fromEntries(
      Object.values(made.storedTables.plan.plan?.refusedSources ?? {}).map(
         ({ name, reason }) => [name, reason],
      ),
   );
   return { made, refused };
}

/** The rows and where they are from, `denied`, or `409 <source> <code>`. */
async function answer(
   served: ServedVersion,
   query: string,
   givens: Record<string, string | number>,
   how?: "compiling",
): Promise<string> {
   const model = await served.model("b.malloy", how);
   try {
      const { compactResult, servedFrom } = await model.runQuery(
         unrecordedAudit(),
         { query, givens },
      );
      const rows = JSON.stringify(compactResult, (_key, v) =>
         typeof v === "bigint" ? Number(v) : v,
      );
      return `${servedFrom ?? "live"} ${rows}`;
   } catch (error) {
      if (error instanceof AccessDeniedError) return `denied ${error.message}`;
      if (error instanceof SourceRefusedError) {
         return `409 ${error.sourceName} ${error.finding.code}`;
      }
      throw error;
   }
}

const good = (fallback: "refuse" | "live") => ({
   dataAsOf: new Date().toISOString(),
   freshnessFallback: fallback,
});

describe("a refused refinement over its base's good table", () => {
   for (const apart of [false, true]) {
      for (const [way, none] of Object.entries(NO_TABLE)) {
         for (const [kind, rule] of Object.entries(RULES)) {
            // Publisher takes no gate or row filter on a source with parameters.
            if (rule.notes && none.reason === "free_parameter") continue;
            it(`keeps ${kind}, with no table for ${way}${apart ? ", in another file" : ""}`, async () => {
               const text = `${rule.notes}KEYS\nsource: ${none.name} is s extend { ${none.body}; ${rule.body} }`;
               const { made, refused } = await version(
                  files(text, { apart, fallback: "refuse" }),
                  ROWS,
               );
               expect(refused as Record<string, string>).toEqual({
                  r: none.reason,
               });
               const served = await servedVersion(
                  made,
                  { s: STORED_ROWS },
                  { entries: { s: good("refuse") } },
               );
               // The same query run live, where the source holds what the table does.
               const live = await version(
                  files(text, { apart, fallback: "live" }),
                  STORED_ROWS,
               );
               const oracle = await servedVersion(live.made, {});
               const seen = new Set<string>();
               for (const role of ["a", "b", "nobody"]) {
                  for (const query of [
                     `run: ${none.call} -> { select: *; order_by: id }`,
                     `run: ${none.call} -> { aggregate: n }`,
                  ]) {
                     const wanted = await answer(oracle, query, { role });
                     expect(wanted).toMatch(/^(live|denied) /);
                     expect(wanted).not.toContain(
                        rule.body.includes("except") ? "note" : "\0",
                     );
                     seen.add(wanted);
                     for (const how of [undefined, "compiling"] as const) {
                        expect(await answer(served, query, { role }, how)).toBe(
                           wanted.replace(/^live /, "database "),
                        );
                     }
                  }
               }
               // The callers do not all get the same: each rule was read.
               expect(seen.size).toBeGreaterThan(2);
            }, 60_000);
         }
      }
   }
});

const REFUSE = "#(materialize) freshness.window=1h freshness.fallback=refuse";
const HELD = `${REFUSE}\nsource: r(least::number) is s extend { where: category = $role, amount > least; except: note }`;
const COUNT = "run: r(least is 0) -> { aggregate: n }";

describe("which base answers a refused refinement", () => {
   it("is one some files away, past sources that store nothing", async () => {
      const { made, refused } = await version(
         {
            "a.malloy": `${RAW}${REFUSE}\nsource: s is raw extend { measure: n is count() }\n`,
            "m.malloy": `import "a.malloy"\nsource: mid is s extend { where: id > 0 }\n`,
            "b.malloy": `${HEAD}import "m.malloy"\n${HELD.replace("is s ", "is mid ")}\n`,
         },
         ROWS,
      );
      expect(refused).toEqual({ r: "free_parameter" });
      const served = await servedVersion(
         made,
         { s: `${ROWS} LIMIT 1` },
         { entries: { s: good("refuse") } },
      );
      expect(await answer(served, COUNT, { role: "a" })).toBe(
         'database [{"n":1}]',
      );
      // Until the model over the tables is there, only a file that imports `s` reads
      // its table; this one does not, and is refused rather than run live.
      expect(await answer(served, COUNT, { role: "a" }, "compiling")).toBe(
         "409 r load-table-unbuilt",
      );
   });

   it("is the next one with a table where the nearest is refused too", async () => {
      const { made, refused } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
${HELD}
${REFUSE}
source: r2 is r(least is 0) extend { where: id > 0 }
`,
         },
         ROWS,
      );
      expect(Object.keys(refused).sort()).toEqual(["r", "r2"]);
      const query = "run: r2 -> { aggregate: n }";
      const built = await servedVersion(
         made,
         { s: `${ROWS} LIMIT 1` },
         { build: "built", entries: { s: good("refuse") } },
      );
      const unbuilt = await servedVersion(made, {}, { build: "unbuilt" });
      for (const how of [undefined, "compiling"] as const) {
         expect(await answer(built, query, { role: "a" }, how)).toBe(
            'database [{"n":1}]',
         );
         expect(await answer(unbuilt, query, { role: "a" }, how)).toStartWith(
            "409 ",
         );
      }
   });

   it("is never one that is only guessed: the refinement is refused for good, whatever the state of that table", async () => {
      const { made, refused } = await version(
         {
            "a.malloy": `${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
#(materialize) freshness.window=1h
source: s2 is raw extend { measure: n is count(); where: id > 1 }
`,
            // An import whose path is not read as text: what s is here is not proven.
            "b.malloy": `${HEAD}import "a\\.malloy"
${REFUSE}
source: r(least::number) is s extend { where: id > 1, amount > least }
`,
         },
         ROWS,
      );
      expect(refused).toEqual({ r: "free_parameter" });
      const bound: Record<string, string>[] = [
         { s2: `${ROWS} LIMIT 1` },
         { s2: `${ROWS} LIMIT 1`, s: `${ROWS} LIMIT 1` },
      ];
      for (const tables of bound) {
         const served = await servedVersion(made, tables, {
            build: `b${Object.keys(tables).length}`,
            entries: { s: good("refuse"), s2: good("live") },
         });
         for (const how of [undefined, "compiling"] as const) {
            expect(await answer(served, COUNT, { role: "a" }, how)).toBe(
               "409 r load-table-unbuilt",
            );
         }
      }
   });

   it("holds nothing by a guess where the text shows the base", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
source: over_raw is raw extend { measure: n is count() }
source: over_table is duckdb.table("raw") extend { primary_key: id; measure: n is count() }
`,
         },
         ROWS,
      );
      const served = await servedVersion(made, {});
      for (const how of [undefined, "compiling"] as const) {
         for (const name of ["over_raw", "over_table"]) {
            expect(
               await answer(
                  served,
                  `run: ${name} -> { aggregate: n }`,
                  { role: "a" },
                  how,
               ),
            ).toBe('live [{"n":3}]');
         }
      }
   });

   it("is refused under no other name: not that of a refinement, nor of a base, with the same definition", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: twin is raw extend { measure: n is count() }
${REFUSE}
source: s is raw extend { measure: n is count() }
${HELD.replace("source: r(", "source: r_twin(")}
${HELD}
`,
         },
         ROWS,
      );
      const unbuilt = await servedVersion(made, {});
      const expired = await servedVersion(
         made,
         { s: `${ROWS} LIMIT 1` },
         {
            build: "expired",
            entries: {
               s: { ...good("refuse"), dataAsOf: "2020-01-01T00:00:00.000Z" },
            },
         },
      );
      for (const how of [undefined, "compiling"] as const) {
         for (const [served, code] of [
            [unbuilt, "load-table-unbuilt"],
            [expired, "load-table-expired"],
         ] as const) {
            expect(await answer(served, COUNT, { role: "a" }, how)).toBe(
               `409 r ${code}`,
            );
         }
      }
   });

   it("names the refinement that the query reads, of two with no table", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
${REFUSE}
source: a_first is s extend { dimension: is_over is amount > $above; where: is_over }
${REFUSE}
source: z_last is a_first extend { where: id > 0 }
`,
         },
         ROWS,
      );
      const unbuilt = await servedVersion(made, {});
      for (const how of [undefined, "compiling"] as const) {
         for (const name of ["a_first", "z_last"]) {
            expect(
               await answer(
                  unbuilt,
                  `run: ${name} -> { aggregate: n }`,
                  { role: "a" },
                  how,
               ),
            ).toBe(`409 ${name} load-table-unbuilt`);
         }
      }
   });

   it("is retried, not answered with the database's words, once the base's table is gone", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
${HELD}
source: joins is raw extend { join_one: r is r(least is 0) on id = r.id }
`,
         },
         ROWS,
      );
      for (const how of [undefined, "compiling"] as const) {
         const build = `gone_${how}`;
         const served = await servedVersion(
            made,
            { s: ROWS },
            { build, entries: { s: good("refuse") } },
         );
         expect(await answer(served, COUNT, { role: "a" }, how)).toBe(
            'database [{"n":2}]',
         );
         await open[0]!.runSQL(`DROP TABLE s_${build}`);
         for (const [query, name] of [
            [COUNT, "r"],
            ["run: joins -> { aggregate: r.n }", "r"],
         ] as const) {
            const refused = await answer(
               served,
               query,
               { role: "a" },
               how,
            ).then(String, (error: Error) => error);
            expect(refused).toBeInstanceOf(StoredTableUnavailableError);
            const { message } = refused as Error;
            expect(message).toContain(`The stored table of source ${name} `);
            expect(message).not.toContain(build);
         }
      }
   });

   it("answers with the database's error where another table of the query is gone, and logs both", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
source: other is duckdb.table("other") extend { primary_key: id }
${REFUSE}
source: r is s extend {
   join_one: other on id = other.id
   dimension: mine is category = $role
   where: mine
   measure: others is other.count()
}
`,
         },
         ROWS,
         ["other"],
      );
      const errors = spyOn(logger, "error").mockImplementation(() => logger);
      const warnings = spyOn(logger, "warn").mockImplementation(() => logger);
      const said = (spy: typeof errors, message: string) =>
         (spy.mock.calls as unknown as [string, { table?: string }][])
            .filter(([first]) => first === message)
            .map(([, { table }]) => table);
      try {
         for (const how of [undefined, "compiling"] as const) {
            const build = `beside_${how}`;
            const served = await servedVersion(
               made,
               { s: ROWS },
               { build, entries: { s: good("refuse") } },
            );
            const ask = () =>
               answer(
                  served,
                  "run: r -> { aggregate: others }",
                  { role: "a" },
                  how,
               ).then(String, (error: Error) => error);
            expect(await ask()).toBe('database [{"others":2}]');
            await open[0]!.runSQL("ALTER TABLE other RENAME TO moved");
            const refused = (await ask()) as Error;
            expect(refused).not.toBeInstanceOf(StoredTableUnavailableError);
            expect(refused.message).toContain("other");
            expect(said(errors, "Query execution error").at(-1)).toBe("other");
            await open[0]!.runSQL("ALTER TABLE moved RENAME TO other");
            await open[0]!.runSQL(`DROP TABLE s_${build}`);
            expect(await ask()).toBeInstanceOf(StoredTableUnavailableError);
            expect(
               said(
                  warnings,
                  "A stored table was gone when a query read it",
               ).at(-1),
            ).toBe(`s_${build}`);
         }
      } finally {
         errors.mockRestore();
         warnings.mockRestore();
      }
   });

   it("answers a simulated query over a simulated table of the base, with live rows", async () => {
      const { made } = await version(
         {
            "b.malloy": `${HEAD}${RAW}${REFUSE}
source: s is raw extend { measure: n is count() }
${HELD}
`,
         },
         ROWS,
      );
      const served = await servedVersion(
         made,
         { s: `${ROWS} LIMIT 1` },
         { entries: { s: good("refuse") } },
      );
      const simulated = spyOn(simulation, "simulationActive").mockReturnValue(
         true,
      );
      try {
         expect(await answer(served, COUNT, { role: "a" })).toBe(
            'database [{"n":2}]',
         );
      } finally {
         simulated.mockRestore();
      }
   });
});
