// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What declares `freshness.fallback="refuse"` and has no table is not computed on the
// warehouse either where the rest of the query is answered from a stored table, nor
// where its whole file could not be planned (docs/freshness.md, 2.1).
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SourceRefusedError } from "../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "./model_query_request";

const HEAD = `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw") extend { primary_key: id }
`;
const keysOf = (fallback: "refuse" | "live") =>
   `freshness.window=1h freshness.fallback=${fallback}`;
const REFUSE = `#(materialize) ${keysOf("refuse")}`;

let root: string;
let duckdb: DuckDBConnection;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-beside-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT *, now()::TIMESTAMP AS seen FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
});

afterEach(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

let count = 0;

async function version(
   texts: Record<string, string>,
   packageFallback?: "refuse",
) {
   const at = path.join(root, `v${++count}`);
   const made = await makeVersion(
      { folder: path.join(at, "files"), directory: path.join(at, "saves") },
      texts,
      duckdb,
      packageFallback
         ? { freshness: { window: "1h", fallback: packageFallback } }
         : null,
   );
   expect(made.version.files.map(({ state }) => state)).toEqual(
      Object.keys(texts).map(() => "saved"),
   );
   return made;
}

/** `made` with the tables `bound`, which hold more than `raw`: an answer says where it is from. */
const serve = (
   made: Awaited<ReturnType<typeof version>>,
   bound: Record<string, string>,
) =>
   servedVersion(made, bound, {
      build: `b${++count}`,
      entries: Object.fromEntries(
         Object.keys(bound).map((name) => [
            name,
            {
               dataAsOf: new Date().toISOString(),
               freshnessFallback: "refuse" as const,
            },
         ]),
      ),
   });
const MORE = "SELECT id, category, amount + 100 AS amount, seen FROM raw";

const HOW = [undefined, "compiling"] as const;

async function answer(
   served: ServedVersion,
   query: string,
   how?: "compiling",
   file = "m.malloy",
): Promise<string> {
   const model = await served.model(file, how);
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
      if (!(error instanceof SourceRefusedError)) throw error;
      return `409 ${error.sourceName} ${error.finding.code}${error.neverBuilt ? " for good" : ""}`;
   }
}

/** `s` is stored; the others read the warehouse, beside `s` or not. */
const beside = (fallback: "refuse" | "live") => {
   const keys = keysOf(fallback);
   return `${HEAD}#(materialize) ${keysOf("refuse")}
source: s is raw extend { measure: n is count(), k is amount.sum() }
source: h is raw extend {
   join_one: s on id = s.id
   measure: a is amount.sum()
   #(materialize) ${keys}
   view: v2 is { where: category = $role; aggregate: a, b is s.k }
   view: plain is { where: category = $role; aggregate: a, b is s.k }
}
#(materialize) ${keys}
query: q2 is h -> { where: category = $role; aggregate: a, b is s.k }
source: o is raw extend {
   where: seen > now - 10 years
   join_one: s on id = s.id
   measure: m is count()
   #(rollup) grain=[category] ${keys}
   measure: total is amount.sum()
}
source: oj is raw extend { join_one: o on id = o.id; join_one: s on id = s.id }
source: over_s is s extend {
   #(materialize) ${keys}
   view: v4 is { where: category = $role; aggregate: k }
}
`;
};

/** Each with its rows where it may answer: `amount` live, and 100 more a row in the table. */
const HELD = [
   { query: "run: h -> v2", names: "h", rows: '[{"a":3,"b":203}]' },
   { query: "run: q2", names: undefined, rows: '[{"a":3,"b":203}]' },
   {
      query: "run: oj -> { aggregate: t is o.total, n is s.n }",
      names: "oj",
      rows: '[{"t":7,"n":3}]',
   },
   {
      query: "run: o -> { aggregate: total, n is s.n }",
      names: "o",
      rows: '[{"total":7,"n":3}]',
   },
];

describe("a refused view, query or rollup beside a stored source", () => {
   for (const { query, names, rows } of HELD) {
      it(`${query}: is refused for good, whether that source's table is good or not`, async () => {
         const made = await version({ "m.malloy": beside("refuse") });
         const built = await serve(made, { s: MORE });
         const unbuilt = await serve(made, {});
         for (const served of [built, unbuilt]) {
            for (const how of HOW) {
               const got = await answer(served, query, how);
               expect(got).toStartWith(`409 ${names} load-table-unbuilt`);
               expect(got).toEndWith(" for good");
            }
         }
      });

      it(`${query}: answers from both under live, as before`, async () => {
         const made = await version({ "m.malloy": beside("live") });
         const served = await serve(made, { s: MORE });
         for (const how of HOW) {
            expect(await answer(served, query, how)).toBe(`database ${rows}`);
         }
      });
   }

   it("holds no query that it does not cover", async () => {
      const made = await version({ "m.malloy": beside("refuse") });
      const served = await serve(made, { s: MORE });
      for (const how of HOW) {
         for (const [query, wanted] of [
            // The same rows as v2, and declared to be answered live.
            ["run: h -> plain", 'database [{"a":3,"b":203}]'],
            [
               "run: h -> { aggregate: a, b is s.k }",
               'database [{"a":7,"b":307}]',
            ],
            [
               "run: o -> { aggregate: m, n is s.n }",
               'database [{"m":3,"n":3}]',
            ],
            [
               "run: oj -> { aggregate: x is o.m, n is s.n }",
               'database [{"x":3,"n":3}]',
            ],
            // Every row of this one is in the table of `s`.
            ["run: over_s -> v4", 'database [{"k":203}]'],
         ] as const) {
            expect(`${query}: ${await answer(served, query, how)}`).toBe(
               `${query}: ${wanted}`,
            );
         }
      }
   });

   it("holds no query that reads its measure as a column of a stored source", async () => {
      const made = await version({
         "m.malloy": `${HEAD}source: o is raw extend {
   where: seen > now - 10 years
   #(rollup) grain=[category] ${keysOf("refuse")}
   measure: total is amount.sum()
}
${REFUSE}
source: kept is o -> { group_by: category; aggregate: total }
source: both is raw extend { join_one: kept on category = kept.category; join_one: o on id = o.id }
`,
      });
      const served = await serve(made, {
         kept: "SELECT 'a' AS category, 1000 AS total",
      });
      for (const how of HOW) {
         expect(
            await answer(
               served,
               "run: both -> { group_by: kept.total, o.category; order_by: total desc, category; limit: 1 }",
               how,
            ),
         ).toStartWith("database ");
         expect(
            await answer(
               served,
               "run: both -> { group_by: x is kept.total; aggregate: y is o.total }",
               how,
            ),
         ).toStartWith("409 ");
      }
   });
});

// `br` reads a given, which the generated build model of a file with `ur` does not
// have, so none of the file's tables can be planned.
const unplanned = (keys: string) => `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw") extend { primary_key: id }
#(materialize) ${keys}
source: s is raw extend { measure: total is amount.sum() }
#(materialize) ${keys}
source: br is raw -> { where: category = $role; group_by: category; aggregate: c is count() }
#(materialize) ${keys}
source: ur is raw extend { join_one: s on id = s.id } -> { group_by: category; aggregate: m is s.total }
source: refines is s extend { where: id > 1 }
source: viewed is raw extend {
   measure: c is count()
   #(materialize) ${keys}
   view: by_category is { group_by: category; aggregate: c }
}
source: plain is raw extend { measure: c is count() }
`;

describe("a file whose stored tables could not be planned", () => {
   const ASKED = {
      s: "run: s -> { aggregate: total }",
      br: "run: br -> { select: * }",
      ur: "run: ur -> { select: *; order_by: category }",
      refines: "run: refines -> { aggregate: total }",
   };
   const GOOD = `${HEAD}${REFUSE}
source: good is raw extend { measure: n is count() }
source: over_good is good extend { where: id > 1 }
`;

   it("holds each source that declares refuse, itself or by the package, and no other", async () => {
      for (const [keys, packageFallback] of [
         [keysOf("refuse"), undefined],
         ["freshness.window=1h", "refuse"],
      ] as const) {
         const made = await version(
            {
               "good.malloy": GOOD,
               "m.malloy": unplanned(keys),
               "z.malloy": `import "m.malloy"
source: afar is s extend { where: id > 2 }
`,
            },
            packageFallback,
         );
         const { plan } = made.storedTables;
         // Views are planned apart from sources, and this one was.
         expect(Object.values(plan.plan!.sources!).map((s) => s.name)).toEqual([
            "good",
            "viewed__by_category__view",
         ]);
         expect(plan.unplanned).toMatchObject({ files: ["m.malloy"] });
         const served = await serve(made, { good: `${MORE} LIMIT 1` });
         for (const how of HOW) {
            for (const [name, query] of Object.entries(ASKED)) {
               expect(await answer(served, query, how)).toBe(
                  // `ur` joins `s` and `refines` is over it: the first that is held is named.
                  `409 ${name === "br" ? "br" : "s"} load-table-unbuilt`,
               );
            }
            expect(
               await answer(served, "run: plain -> { aggregate: c }", how),
            ).toBe('live [{"c":3}]');
            // Its view is planned, so only what the view covers is held.
            expect(
               await answer(served, "run: viewed -> by_category", how),
            ).toBe("409 viewed load-table-unbuilt");
            expect(
               await answer(served, "run: viewed -> { aggregate: c }", how),
            ).toBe('live [{"c":3}]');
            expect(
               await answer(
                  served,
                  "run: afar -> { aggregate: total }",
                  how,
                  "z.malloy",
               ),
            ).toBe("409 s load-table-unbuilt");
            // The rest of the package is planned, and answers from its tables.
            expect(
               await answer(
                  served,
                  "run: good -> { aggregate: n }",
                  how,
                  "good.malloy",
               ),
            ).toBe('database [{"n":1}]');
         }
      }
   });

   it("holds nothing under live", async () => {
      const made = await version({ "m.malloy": unplanned(keysOf("live")) });
      expect(made.storedTables.plan.unplanned).toEqual({
         files: ["m.malloy"],
         refusing: [],
      });
      const served = await serve(made, {});
      for (const how of HOW) {
         for (const query of Object.values(ASKED)) {
            expect(await answer(served, query, how)).toStartWith("live ");
         }
      }
   });

   it("holds a stored source that may answer live for its view that was left out, and not for its table", async () => {
      const made = await version({
         "m.malloy": `${HEAD}#(materialize) ${keysOf("live")}
source: b is raw extend {
   measure: n is count()
   #(materialize) ${keysOf("refuse")}
   view: v is { group_by: category; aggregate: n; order_by: category }
}
`,
      });
      const { plan } = made.storedTables;
      const { sources, ...rest } = plan.plan!;
      const [b, ...views] = Object.values(sources!).sort(
         (x, y) => x.name.length - y.name.length,
      );
      expect([b!.name, ...views.map(({ name }) => name)]).toEqual([
         "b",
         "b__v__view",
      ]);
      // As the plan is when only the views of the file could not be planned.
      const without = {
         ...made,
         storedTables: {
            ...made.storedTables,
            plan: {
               ...plan,
               plan: { ...rest, sources: { [b!.sourceID]: b! } },
               unplanned: {
                  files: ["m.malloy"],
                  refusing: [
                     { sourceID: b!.sourceID, name: "b", heldFor: ["v"] },
                  ],
               },
            },
         },
      };
      const unbuilt = await serve(without, {});
      const built = await serve(without, { b: `${MORE} LIMIT 1` });
      for (const how of HOW) {
         expect(await answer(unbuilt, "run: b -> v", how)).toBe(
            "409 b load-table-unbuilt",
         );
         expect(await answer(built, "run: b -> v", how)).toBe(
            'database [{"category":"a","n":1}]',
         );
         expect(await answer(built, "run: b -> { aggregate: n }", how)).toBe(
            'database [{"n":1}]',
         );
      }
   });

   it("says why a source that may answer live is refused, and names of it what the caller may see", async () => {
      const made = await version({
         "m.malloy": `${unplanned(keysOf("live"))}source: open is raw extend {
   measure: c is count()
   #(rollup) grain=[category] ${keysOf("refuse")}
   measure: total is amount.sum()
   #(rollup) grain=[category] ${keysOf("refuse")}
   internal measure: secret_total is amount.max()
}
source: reads is raw extend { join_one: open on id = open.id; measure: total is id.sum() }
query: hidden_q is open -> { aggregate: c }
query: shown_q is open -> { aggregate: c }
`,
         "index.malloy": `import "m.malloy"
export { open, reads, shown_q }
`,
         "narrow.malloy": `import "m.malloy"
export { reads }
`,
      });
      const { plan } = made.storedTables;
      const all = Object.values({
         ...plan.plan!.sources,
         ...plan.plan!.refusedSources,
      });
      const url = all[0]!.sourceID.split("@")[1]!.replace(/\.p[^/]*$/, "");
      const held = {
         ...made,
         storedTables: {
            ...made.storedTables,
            plan: {
               ...plan,
               unplanned: {
                  files: ["m.malloy"],
                  refusing: [
                     {
                        sourceID: `open@${url}`,
                        name: "open",
                        heldFor: [
                           "hidden_q",
                           "secret_total",
                           "shown_q",
                           "total",
                        ],
                     },
                  ],
               },
            },
         },
      };
      const served = await servedVersion(held, {}, { curated: true });
      for (const how of HOW) {
         const said = async (file: string, query: string, hidden = false) => {
            const model = await served.model(file, how);
            const error = await model
               .runQuery(
                  unrecordedAudit(),
                  { query, givens: { role: "a" } },
                  QueryPrivileges.of({ includeHiddenFilesAndSources: hidden }),
               )
               .then(String, (e: Error) => e);
            expect(error).toBeInstanceOf(SourceRefusedError);
            const { message, finding } = error as SourceRefusedError;
            expect(finding.code).toBe("load-table-unbuilt");
            expect(message).toContain("build-plan-incomplete");
            expect(message).not.toContain("secret_total");
            expect(message).not.toContain("It never answers live");
            return { message, says: finding.message };
         };
         for (const query of [
            "run: open -> { aggregate: c }",
            "run: reads -> { aggregate: open.c }",
         ]) {
            const { message, says } = await said("index.malloy", query);
            expect(says).toBe(
               "A stored view, query or rollup of it is not planned yet.",
            );
            expect(message).toContain(
               '("shown_q", "total") never answers live',
            );
            const all = await said("index.malloy", query, true);
            expect(all.message).toContain('("hidden_q", "shown_q", "total")');
         }
         // `open` is not published here, so neither it nor what is of it is named.
         const { message, says } = await said(
            "narrow.malloy",
            "run: reads -> { aggregate: open.c }",
         );
         expect(says).toBe(
            "A stored view, query or rollup of a source it reads is not planned yet.",
         );
         expect(message).not.toMatch(/total|_q|\bopen\b/);
      }
   });
});
