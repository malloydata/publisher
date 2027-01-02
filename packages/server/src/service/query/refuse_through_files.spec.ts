// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `freshness.fallback="refuse"` holds a source also for a query whose file does not
// import what declares it (docs/freshness.md, 2.1): `a.malloy` declares, `b.malloy`
// extends, `c.malloy` imports only `b.malloy`, and `d.malloy` only `c.malloy`.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SourceRefusedError, StoredTableUnavailableError } from "../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { unrecordedAudit } from "../governance/access_record";
import { compileURL } from "../core/compile_root";
import { mkSourceID } from "../core/source_identity";
import { PackageMaterialization } from "../materialization/package_materialization";
import {
   REFUSE_THROUGH_FILES_CODE,
   refuseThroughFilesWarnings,
} from "../materialization/plan/refuse_through_files";

type Fallback = "refuse" | "live";
/** What `a.malloy` declares, and the file. */
const UNSEEN = /(Source |`)(s|sq|sv|mq|never)\b|\ba\.malloy/;
const HOW = [undefined, "compiling"] as const;
/** Only its saved models read a version's tables through files. */
const SAVED = [undefined] as const;

const files = (fallback: Fallback): Record<string, string> => {
   const stored = `#(materialize) freshness.window=1h freshness.fallback=${fallback}`;
   return {
      "a.malloy": `source: raw is duckdb.table("raw") extend { primary_key: id; measure: cnt is count() }
${stored}
source: s is duckdb.table("raw") extend { primary_key: id; measure: n is count() }
${stored}
source: sq is duckdb.table("raw") -> { group_by: category; aggregate: c is count() }
source: sv is raw extend {
   ${stored}
   view: v is { group_by: category; aggregate: c is count() }
}
${stored}
query: mq is raw -> { group_by: category; aggregate: c is count() }
source: namesake is raw extend {
   join_one: sq is raw extend { dimension: k is 1 } on id = sq.id
}
source: never is raw extend {
   #(rollup) grain=[category] freshness.window=1h freshness.fallback=${fallback}
   measure: bad is amount.sum() { where: seen > now - 10 years }
}
`,
      "b.malloy": `import "a.malloy"
source: x is s extend { where: id > 0 }
source: x0 is s extend { dimension: x_id is id }
source: xq is sq extend { where: c > 0 }
source: xj is raw extend { join_one: j is s on id = j.id }
source: xi is raw extend { join_one: j is s extend { dimension: up is upper(category) } on id = j.id }
source: xv is sv extend { where: id > 0 }
source: xn is never extend { dimension: up is upper(category) }
query: placed is s extend { dimension: up is upper(category) } -> { group_by: up }
#(materialize) freshness.window=1h
source: good is s extend { where: id > 1 }
source: plain is raw extend { where: id > 0 }
source: xl is namesake extend { where: id > 0 }
`,
      "c.malloy": `import "b.malloy"
source: y is x extend { except: amount }
source: y0 is x0 extend { dimension: y_id is id }
source: yq is xq extend { dimension: up is upper(category) }
source: yj is xj extend { where: id > 0 }
source: yi is xi extend { where: id > 0 }
source: yv is xv extend { dimension: up is upper(category) }
source: yn is xn extend { dimension: down is lower(category) }
source: y_rows is y -> { group_by: id }
query: nq is y -> { aggregate: n }
source: hidden is x extend { except: amount }
source: hidden_user is hidden extend { where: id > 1 }
source: over_good is good extend { except: amount }
source: mine is plain extend { measure: n is count() }
export { x, y, y0, yq, yj, yi, yv, yn, y_rows, nq, hidden_user, over_good, mine, plain }
`,
      "d.malloy": `import "c.malloy"
source: w is y extend { where: id > 1 }
source: w0 is y0 extend { dimension: w_id is id }
`,
      // Knows neither y0 nor x0, and sorts before the file that declares w0.
      "aa.malloy": `import { w0 } from "d.malloy"
source: e is w0 extend { dimension: e_id is id }
`,
      "index.malloy": `import { y, x, nq } from "c.malloy"
export { y, x, nq }
`,
      "names.malloy": `import { placed } from "b.malloy"
import { raw, renamed is mq } from "a.malloy"
export { placed, renamed }
`,
      "sees.malloy": `import "a.malloy"
import "b.malloy"
source: seen is x extend { where: id > 1 }
`,
   };
};

/** Each reaches `s` or `sq` through files. */
const HELD: readonly (readonly [file: string, query: string])[] = [
   ["b", "run: x -> { aggregate: n }"],
   ["c", "run: x -> { aggregate: n }"],
   ["c", "run: y -> { aggregate: n }"],
   ["c", "run: yq -> { group_by: category }"],
   ["c", "run: yj -> { group_by: j.category }"],
   ["c", "run: yi -> { group_by: j.category }"],
   ["c", "run: y_rows -> { select: id }"],
   ["c", "run: nq"],
   ["c", "run: hidden_user -> { aggregate: n }"],
   ["c", "run: y extend { where: id > 1 } -> { group_by: id }"],
   ["d", "run: w -> { aggregate: n }"],
   ["aa", "run: w0 -> { aggregate: n }"],
   ["aa", "run: e -> { aggregate: n }"],
   ["index", "run: x -> { aggregate: n }"],
   ["index", "run: y -> { aggregate: n }"],
   ["c", "run: placed"],
];
/** Held too, and with a good table still: its file has no source to read that from. */
const QUERY_ALONE = [["names", "run: placed"]] as const;
/** Held too, and answered live where a good table cannot answer, as in one file. */
const DECLARED_IN_QUERY = [
   ["c", "source: z is y extend { where: id > 1 }\nrun: z -> { aggregate: n }"],
] as const;
/** Over the same warehouse table and no refused source, or under another name. */
const LIVE = [
   ["c", "run: mine -> { aggregate: n }"],
   ["c", "run: plain -> { aggregate: cnt }"],
   ["c", "run: yn -> { aggregate: cnt }"],
   ["c", "run: xl -> { group_by: sq.k }"],
   ["b", "run: xv -> v"],
   ["c", "run: yv -> v"],
   ["names", "run: renamed"],
] as const;

let root: string;
let duckdb: DuckDBConnection;
const made = {} as Record<Fallback, Awaited<ReturnType<typeof makeVersion>>>;
let count = 0;

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-files-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT *, now()::TIMESTAMP AS seen FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
   for (const fallback of ["refuse", "live"] as const) {
      made[fallback] = await version(files(fallback), fallback);
   }
}, 120_000);

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const version = (texts: Record<string, string>, name: string) =>
   makeVersion(
      {
         folder: path.join(root, name, "files"),
         directory: path.join(root, name, "saves"),
      },
      texts,
      duckdb,
   );

const TABLES = {
   s: "SELECT * FROM raw LIMIT 2",
   sq: "SELECT category, 1 AS c FROM raw LIMIT 1",
   good: "SELECT * FROM raw LIMIT 1",
};

const serve = (
   fallback: Fallback,
   names: readonly (keyof typeof TABLES)[],
   asOf = new Date(),
) =>
   servedVersion(
      made[fallback],
      Object.fromEntries(names.map((name) => [name, TABLES[name]])),
      {
         build: `b${++count}`,
         entries: Object.fromEntries(
            names.map((name) => [
               name,
               {
                  dataAsOf: (name === "good" ? new Date() : asOf).toISOString(),
                  freshnessFallback: name === "good" ? "live" : fallback,
               },
            ]),
         ),
      },
   );

async function answer(
   served: ServedVersion,
   [file, query]: readonly [string, string],
   how?: "compiling",
): Promise<string> {
   const model = await served.model(`${file}.malloy`, how);
   try {
      const { servedFrom } = await model.runQuery(unrecordedAudit(), { query });
      return servedFrom ?? "live";
   } catch (error) {
      if (error instanceof StoredTableUnavailableError) return "503";
      if (!(error instanceof SourceRefusedError)) throw error;
      // What the queried file does not know is not named.
      if (file !== "b") expect(error.message).not.toMatch(UNSEEN);
      return `409 ${error.finding.code}`;
   }
}

async function each(
   served: ServedVersion,
   queries: readonly (readonly [string, string])[],
   hows: readonly (undefined | "compiling")[] = HOW,
): Promise<string[]> {
   const out: string[] = [];
   for (const how of hows) {
      for (const at of queries) {
         out.push(`${at.join(" | ")}: ${await answer(served, at, how)}`);
      }
   }
   return out;
}

const all = (
   queries: readonly (readonly [string, string])[],
   expected: string,
   hows: readonly unknown[] = HOW,
): string[] =>
   hows.flatMap(() => queries.map((at) => `${at.join(" | ")}: ${expected}`));

describe("a refuse source reached through files", () => {
   it("is refused while its table is not built, or expired", async () => {
      const queries = [...HELD, ...DECLARED_IN_QUERY, ...QUERY_ALONE];
      const unbuilt = await serve("refuse", []);
      expect(await each(unbuilt, queries)).toEqual(
         all(queries, "409 load-table-unbuilt"),
      );
      const day = 24 * 3_600_000;
      const old = new Date(Date.now() - 3 * day);
      const expired = await serve("refuse", ["s", "sq"], old);
      expect(await each(expired, queries)).toEqual(
         all(queries, "409 load-table-expired"),
      );
   }, 120_000);

   it("is answered from its table once built", async () => {
      const served = await serve("refuse", ["s", "sq"]);
      expect(await each(served, HELD, SAVED)).toEqual(
         all(HELD, "database", SAVED),
      );
      // As in a file that imports it: a table does not answer what the query declares.
      expect(await each(served, DECLARED_IN_QUERY, SAVED)).toEqual(
         all(DECLARED_IN_QUERY, "live", SAVED),
      );
      expect(await each(served, QUERY_ALONE, SAVED)).toEqual(
         all(QUERY_ALONE, "409 load-table-withdrawn", SAVED),
      );
      served.lose("s");
      const lost = HELD.filter(([, query]) => !query.includes("yq"));
      expect(await each(served, lost, SAVED)).toEqual(all(lost, "503", SAVED));
   }, 120_000);

   it("stops at the first source whose own table answers", async () => {
      const over = [["c", "run: over_good -> { aggregate: n }"]] as const;
      const served = await serve("refuse", ["good"]);
      expect(await each(served, over, SAVED)).toEqual(
         all(over, "database", SAVED),
      );
      const without = await serve("refuse", []);
      expect(await each(without, over)).toEqual(
         all(over, "409 load-table-unbuilt"),
      );
   }, 120_000);

   it("holds a refused rollup's measure too, and nothing else of its source", async () => {
      const bad = [
         ["b", "run: xn -> { aggregate: bad }"],
         ["c", "run: yn -> { aggregate: bad }"],
      ] as const;
      const served = await serve("refuse", []);
      expect(await each(served, bad)).toEqual(
         all(bad, "409 load-table-unbuilt"),
      );
   }, 120_000);

   it("holds nothing else, nor a stored view or query under another name", async () => {
      const served = await serve("refuse", []);
      expect(await each(served, LIVE)).toEqual(all(LIVE, "live"));
   }, 120_000);

   it("holds nothing under a live fallback", async () => {
      const queries = [...HELD, ...DECLARED_IN_QUERY, ...QUERY_ALONE, ...LIVE];
      const served = await serve("live", []);
      expect(await each(served, queries)).toEqual(all(queries, "live"));
   }, 120_000);
});

describe("the 409", () => {
   it("does not name another source of the file for the refused one", async () => {
      const texts = {
         ...files("refuse"),
         "shadow.malloy": `import "b.malloy"
source: s is duckdb.table("raw") extend { measure: rows is count() }
`,
      };
      const served = await servedVersion(
         await version(texts, "shadow"),
         {},
         { build: "b", entries: {} },
      );
      const refusalIn = async (file: string) => {
         const model = await served.model(`${file}.malloy`);
         return model
            .runQuery(unrecordedAudit(), {
               query: "run: x -> { group_by: id }",
            })
            .then(
               () => "live",
               (error: SourceRefusedError) => error.sourceName,
            );
      };
      expect(await refusalIn("b")).toBe("s");
      expect(await refusalIn("shadow")).toBe("x");
   }, 120_000);
});

describe("a source that only a join written in place, or a refusal, reaches", () => {
   const stored =
      "#(materialize) freshness.window=1h freshness.fallback=refuse";
   const texts = {
      "a.malloy": `##! experimental.givens
given: role :: string is 'a'
${stored}
source: s is duckdb.table("raw") extend { primary_key: id }
${stored}
source: refused is duckdb.table("raw") extend {
   dimension: is_mine is category = $role
   where: is_mine
}
`,
      "b.malloy": `import "a.malloy"
source: joined is duckdb.table("raw") extend {
   join_one: j is s extend { dimension: up is upper(category) } on id = j.id
}
source: over is refused extend { dimension: over_id is id }
`,
      "c.malloy": `import "b.malloy"
`,
   };

   it("is held, and warned of", async () => {
      const one = await version(texts, "in_place");
      expect(Object.values(one.storedTables.plan.sourceBases)).toHaveLength(1);
      expect(
         Object.values(one.storedTables.plan.plan?.refusedSources ?? {}).map(
            ({ name }) => name,
         ),
      ).toEqual(["refused"]);
      const served = await servedVersion(one, {}, { build: "b", entries: {} });
      const queries = [["c", "run: joined -> { group_by: j.up }"]] as const;
      expect(await each(served, queries)).toEqual(
         all(queries, "409 load-table-unbuilt"),
      );
      expect(
         one.storedTables.warnings
            .filter(({ code }) => code === REFUSE_THROUGH_FILES_CODE)
            .map(({ model, message }) => `${model} ${message}`),
      ).toEqual([
         expect.stringContaining(
            "c.malloy In `c.malloy`, `joined` and `over` are",
         ),
      ]);
   }, 120_000);
});

describe("the warning", () => {
   const told = ({ message }: { message?: string }) =>
      [...message!.split(" written over ")[0]!.matchAll(/`([^`]+)`/g)]
         .slice(1)
         .map(([, name]) => name);
   const warningsOf = (fallback: Fallback) =>
      made[fallback].storedTables.warnings.filter(
         ({ code }) => code === REFUSE_THROUGH_FILES_CODE,
      );

   it("is one for each file, and tells of a source once, in the file that declares it or the first that imports it", () => {
      expect(
         warningsOf("refuse").map((w) => [w.model, w.subject, told(w)]),
      ).toEqual([
         ["aa.malloy", "e", ["e"]],
         [
            "c.malloy",
            "x",
            ["x", "x0", "xi", "xn", "placed", "good", "y", "y0", "yq", "yi"],
         ],
         ["d.malloy", "w", ["w", "w0"]],
      ]);
      const [one, many, two] = warningsOf("refuse").map((w) => w.message);
      expect(one).toStartWith("In `aa.malloy`, `e` is written over a source");
      expect(many).toContain("`yi` and 5 more are written over");
      expect(two).toContain("`w` and `w0` are written over");
   });

   it("names nothing that is refused, or where it is declared", () => {
      for (const { message } of warningsOf("refuse")) {
         expect(message).not.toMatch(UNSEEN);
         expect(message).toContain("409 SOURCE_REFUSED");
      }
   });

   it("is not given for a file that imports what is refused", () => {
      const of = warningsOf("refuse").map(({ model }) => model);
      expect(of).not.toContain("sees.malloy");
      expect(of).not.toContain("b.malloy");
   });

   it("is given for what no plan could name", async () => {
      const served = await serve("refuse", []);
      const { sourceBases } = made.refuse.storedTables.plan;
      const sourceID = mkSourceID("s", compileURL("a.malloy").href);
      const model = await served.model("c.malloy", "compiling");
      const subjects = refuseThroughFilesWarnings(
         {
            plan: null,
            heldRollups: {},
            unplanned: { files: [], refusing: [{ name: "s", sourceID }] },
            sourceBases,
         },
         [["c.malloy", model.getModelDef()!]],
         path.join(root, "refuse", "files"),
      ).flatMap(told);
      expect(subjects).toContain("y");
      expect(subjects).not.toContain("yq");
   });

   it("stays where the server's settings refuse the table of what it names", () => {
      const materialization = new PackageMaterialization({} as never);
      materialization["version"] = {
         stored: made.refuse.storedTables,
      } as never;
      Object.defineProperty(materialization["plan"], "buildPlan", {
         value: { refusedSources: { x: { name: "x", modelPath: "c.malloy" } } },
      });
      expect(
         materialization["gateJoinFreshnessWarnings"]().map((w) => w.subject),
      ).toContain("x");
   });

   it("is not given under live", () => {
      expect(warningsOf("live")).toEqual([]);
   });
});
