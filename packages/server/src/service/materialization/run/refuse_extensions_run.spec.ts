// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every source that extends or joins one declared `freshness.fallback="refuse"`
 * is refused with it while no table of it serves (docs/inputs.md, section 5),
 * wherever the extension is written: Malloy records no base for an extension of
 * a table-backed source. One table that serves answers them all.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import { SourceRefusedError } from "../../../errors";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { runToSettled } from "../../../test_helpers/materialization_service_harness";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import { REFUSE_THROUGH_FILES_CODE } from "../plan/refuse_through_files";
import { runStoreBindingResolverFor } from "./run_history";
import { heldModel } from "../../../test_helpers/spec_environment";

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) AS t(id, k, amount)",
   },
} as const;

/** Each shape, by its file, reading what `strict` stores. */
const SHAPES: Record<string, [file: string, query: string]> = {
   itself: ["base", "strict -> { aggregate: n }"],
   "a where: in its file": ["base", "same_where -> { aggregate: n }"],
   "an except: in its file": ["base", "same_except -> { aggregate: n }"],
   "an include: in its file": ["base", "narrowed -> { aggregate: n }"],
   "an include: and an extend": ["base", "narrowed_more -> { aggregate: n }"],
   "a query over an include:": ["base", "narrowed_rows -> { select: k }"],
   "an include: in another file": ["imp", "far_narrowed -> { aggregate: n }"],
   "one after an emoji": ["wide", "wide -> { aggregate: n }"],
   "a join after an emoji": ["wide", "wide_join -> { group_by: s.k }"],
   "one of a renaming after an emoji": [
      "wide",
      "wide_last -> { aggregate: n }",
   ],
   "a join to it": ["base", "join_strict -> { group_by: s.k }"],
   "a join to an extension": ["base", "join_where -> { group_by: s.k }"],
   "a join to one written in place": [
      "base",
      "join_in_place -> { group_by: s.k }",
   ],
   "one in another file": ["imp", "far -> { aggregate: n }"],
   "an extension of that": ["imp", "far2 -> { group_by: twice }"],
   "a join to that": ["imp", "far_join -> { group_by: s.k }"],
   "one a further file reaches": ["third", "third -> { aggregate: n }"],
   "a query over that": ["third", "over -> { select: id }"],
   "one the query writes": [
      "base",
      "strict extend { except: amount } -> { group_by: id }",
   ],
   "one the query writes over another file's": [
      "imp",
      "far extend { except: amount } -> { group_by: id }",
   ],
   "a join the query writes": [
      "imp",
      "raw extend { join_one: s is far extend { except: amount } on id = s.id } -> { group_by: s.k }",
   ],
   "one over one the query declares": [
      "imp",
      "source: mine is far extend { where: id > 0 }\nsource: more is mine extend { except: amount }\nrun: more -> { aggregate: n }",
   ],
   "a join to one the query declares": [
      "base",
      "source: mine is strict extend { except: amount }\nsource: j is raw extend { join_one: s is mine on id = s.id }\nrun: j -> { group_by: s.k }",
   ],
   "one the query declares": [
      "base",
      "source: mine is strict extend { where: id > 0 }\nrun: mine -> { aggregate: n }",
   ],
   "one the query declares after a comment": [
      "base",
      "// é ü \u{1F600} comment\nsource: mine is strict extend { except: amount }\nrun: mine -> { aggregate: n }",
   ],
   "a renaming the query declares": [
      "base",
      "source: mine is strict\nsource: more is mine extend { where: id > 0 }\nrun: more -> { aggregate: n }",
   ],
   "one the query writes under an escaped name": [
      "base",
      "`\\strict` extend { except: amount } -> { group_by: id }",
   ],
   "one the query declares over an escaped name": [
      "base",
      "source: mine is `st\\u0072ict` extend { except: amount }\nrun: mine -> { aggregate: n }",
   ],
   "one a file writes over an escaped name": [
      "base",
      "same_escaped -> { aggregate: n }",
   ],
   "a join in a stage of the query": [
      "base",
      "raw -> { extend: { join_one: s is strict extend { except: amount } on id = s.id } group_by: s.k }",
   ],
   "a query over one it declares": [
      "imp",
      "source: mine is far extend { where: id > 0 }\nsource: over is mine -> { group_by: id }\nrun: over -> { select: id }",
   ],
};
const files = (fallback: string): Record<string, string> => ({
   "base.malloy": `##! experimental { access_modifiers }
source: raw is warehouse.table('ev') extend { primary_key: id }
#(materialize) freshness.window="1d" freshness.fallback="${fallback}"
source: strict is warehouse.table('ev') extend { primary_key: id; measure: n is count() }
source: same_where is strict extend { where: id > 0 }
source: same_except is strict extend { except: amount }
source: same_escaped is \`\\strict\` extend { except: amount }
source: narrowed is strict include { public: * }
source: narrowed_more is strict include { public: *; private: amount } extend { where: id > 0 }
source: narrowed_rows is strict include { public: * } -> { group_by: k }
source: join_strict is raw extend { join_one: s is strict on id = s.id }
source: join_where is raw extend { join_one: s is same_where on id = s.id }
source: join_in_place is raw extend { join_one: s is strict extend { except: amount } on id = s.id }
`,
   "imp.malloy": `##! experimental { access_modifiers }
import "base.malloy"
source: far_narrowed is strict include { public: * } extend { where: id > 0 }
source: far is strict extend { where: id > 0 }
source: far2 is far extend { dimension: twice is id * 2 }
source: far_join is raw extend { join_one: s is far on id = s.id }
source: far_rows is far -> { group_by: id }
#(materialize) freshness.window="30d" freshness.fallback="refuse"
source: by_k is far -> { group_by: k; aggregate: c is count() }
source: by_k_upper is by_k extend { dimension: up is upper(k) }
source: by_k_joined is by_k extend {
  join_one: s is strict extend { except: amount } on c = s.id
}
`,
   // Malloy counts an emoji as one character, which moves the places after it.
   "wide.malloy": `// é ü \u{1F600} \u{1F600}
import "base.malloy"
source: wide is strict extend { except: amount }
/* \u{1F600} */ source: wide_join is raw extend { join_one: s is wide extend { where: id > 0 } on id = s.id }
source: wide_rename is strict
source: wide_last is wide_rename extend { except: amount }
`,
   "third.malloy": `import "imp.malloy"
source: third is far2 extend { except: amount }
source: over is far_rows extend {}
`,
});

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const every = (answer: string) =>
   Object.fromEntries(Object.keys(SHAPES).map((shape) => [shape, answer]));

usePackageLoadPool();

describe("a source that extends or joins one declared refuse", () => {
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let root: string;
   let env: Environment;
   let restoreSettings: () => void;

   beforeEach(() => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
   });
   afterEach(async () => {
      setSystemTime();
      await env?.closeAllConnections();
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   async function load(
      fallback: string,
      written = files(fallback),
   ): Promise<void> {
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("refuse-ext-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(`${envPath}/${PKG}`, written, {
         manifest: { name: PKG, description: "fixture" },
      });
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.addPackage(PKG);
   }

   const pkg = (reload = false) =>
      env.getPackage(parsePackageName(PKG), reload);

   async function build(): Promise<void> {
      const run = await runToSettled(
         serviceOverEnvironment(
            () => repo,
            () => env,
         ),
         repo,
         ENV,
         PKG,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
   }

   /** What answers each shape: `database`, `live`, or the refusal's code. */
   async function answers(
      shapes: typeof SHAPES = SHAPES,
   ): Promise<Record<string, string>> {
      const out: Record<string, string> = {};
      for (const [shape, [file, query]] of Object.entries(shapes)) {
         try {
            const served = await (await heldModel(
               await pkg(),
               `${file}.malloy`,
            ))!.runQuery(unrecordedAudit(), {
               query: query.includes("run:") ? query : `run: ${query}`,
            });
            out[shape] = served.servedFrom ?? "live";
         } catch (error) {
            if (!(error instanceof SourceRefusedError)) throw error;
            // A file that does not import it has no source by that name.
            expect(error.sourceName).toBe(
               file === "third" ? query.split(" ")[0] : "strict",
            );
            out[shape] = error.finding.code;
         }
      }
      return out;
   }

   /** The stored table retyped outside its build, so the next bind leaves it out. */
   async function withdraw(): Promise<void> {
      const connection = await env.getMalloyConnection("warehouse");
      const { rows } = await connection.runSQL(
         "SELECT table_name AS t FROM duckdb_tables() WHERE table_name LIKE '%strict%'",
      );
      expect(rows.length).toBe(1);
      await connection.runSQL(
         `ALTER TABLE "${rows[0].t}" ALTER COLUMN amount TYPE VARCHAR`,
      );
      await pkg(true);
   }

   it("is refused with it, and is answered from its table while that serves", async () => {
      await load("refuse");
      expect(await answers()).toEqual(every("load-table-unbuilt"));
      await build();
      const built = await answers();
      expect(built).toEqual({
         ...every("database"),
         // A good table does not answer a source that the query declares: that
         // one is answered live, and refused only while no table serves.
         "one the query declares": "live",
         "one the query declares over an escaped name": "live",
         "one over one the query declares": "live",
         "one the query declares after a comment": "live",
         "a renaming the query declares": "live",
         "a join to one the query declares": "live",
         "a query over one it declares": "live",
      });
      setSystemTime(new Date(Date.now() + 3 * 86_400_000));
      expect(await answers()).toEqual(every("load-table-expired"));
      setSystemTime();
      await withdraw();
      expect(await answers()).toEqual(every("load-table-withdrawn"));
   }, 120_000);

   it("is refused below more emojis than its declaration has characters", async () => {
      const below = ([name, text]: [string, string]) => {
         const [first, ...rest] = text.split("\n");
         const emojis = `// ${"\u{1F600}".repeat(300)}`;
         return [name, [first, emojis, ...rest].join("\n")];
      };
      await load(
         "refuse",
         Object.fromEntries(
            Object.entries(files("refuse")).map(below),
         ) as Record<string, string>,
      );
      expect(await answers()).toEqual(every("load-table-unbuilt"));
      await build();
      // Malloy does not say where the stored source ends, so its table does
      // not serve, and nothing built on it is answered live.
      expect(await answers()).toEqual(every("load-table-withdrawn"));
   }, 120_000);

   it("answers live in the same states under a live fallback", async () => {
      await load("live");
      expect(await answers()).toEqual(every("live"));
      await build();
      setSystemTime(new Date(Date.now() + 3 * 86_400_000));
      expect(await answers()).toEqual(every("live"));
      setSystemTime();
      await withdraw();
      expect(await answers()).toEqual(every("live"));
   }, 120_000);

   it("still answers a source whose own table serves, but not what that joins live", async () => {
      await load("refuse");
      await build();
      setSystemTime(new Date(Date.now() + 3 * 86_400_000));
      expect(
         await answers({
            "its own table": ["imp", "by_k -> { select: c }"],
            "an extension of it": ["imp", "by_k_upper -> { group_by: up }"],
            "a join it declares": ["imp", "by_k_joined -> { group_by: s.k }"],
         }),
      ).toEqual({
         "its own table": "database",
         "an extension of it": "database",
         "a join it declares": "load-table-expired",
      });
   }, 120_000);

   it("holds a query whose table is gone to a refuse source only where its live rows are that source's", async () => {
      const rows = (of: string, of2: string) =>
         `${of} -> { group_by: k; aggregate: a is ${of2} }`;
      await load("refuse", {
         "base.malloy": `source: raw is warehouse.table('ev') extend { primary_key: id }
#(materialize) name="t_plain"
source: plain is ${rows("raw", "amount.sum()")}
#(materialize) name="t_strict" freshness.fallback="refuse"
source: strict is ${rows("raw", "amount.max()")}
#(materialize) name="t_over"
source: over is ${rows("strict", "a.sum()")}
#(materialize) name="t_joined"
source: joined is raw extend { join_one: s is strict on k = s.k } -> { group_by: k; aggregate: a is s.a.max() }
source: plain_more is plain extend { dimension: twice is a * 2 }
source: plain_join is plain extend { join_one: s is strict on k = s.k }
`,
      });
      await build();
      const connection = await env.getMalloyConnection("warehouse");
      const ran = async (query: string) => {
         try {
            const served = await (await heldModel(
               await pkg(),
               "base.malloy",
            ))!.runQuery(unrecordedAudit(), { query: `run: ${query}` });
            return served.servedFrom ?? "live";
         } catch {
            return "not answered";
         }
      };
      const all = async () => ({
         plain: await ran("plain -> { select: a }"),
         "an extension of it": await ran("plain_more -> { select: twice }"),
         "its join to strict": await ran("plain_join -> { group_by: s.a }"),
         "one built on strict": await ran("over -> { select: a }"),
         "one that joins strict": await ran("joined -> { select: a }"),
         strict: await ran("strict -> { select: a }"),
      });
      const served = {
         plain: "database",
         "an extension of it": "database",
         "its join to strict": "database",
         "one built on strict": "database",
         "one that joins strict": "database",
         strict: "database",
      };
      expect(await all()).toEqual(served);
      for (const table of ["t_plain", "t_over", "t_joined"]) {
         await connection.runSQL(`DROP TABLE "${table}"`);
      }
      const gone = {
         ...served,
         plain: "live_fallback",
         "an extension of it": "live_fallback",
         "its join to strict": "not answered",
         "one built on strict": "not answered",
         "one that joins strict": "not answered",
      };
      expect(await all()).toEqual(gone);
      await connection.runSQL(`DROP TABLE "t_strict"`);
      expect((await all()).strict).toBe("not answered");
   }, 120_000);

   it("does not refuse a query that is built on neither, unless its own source names one", async () => {
      await load("refuse");
      const OWN = "source: mine is raw extend { dimension:";
      expect(
         await answers({
            "over the same table": ["base", "raw -> { group_by: k }"],
            "a source of its own": [
               "base",
               `${OWN} up is upper(k) }\nrun: mine -> { group_by: up }`,
            ],
            "a comment that names one": [
               "base",
               `${OWN} up is 'strict' } // strict\nrun: mine -> { group_by: up }`,
            ],
            // The name is all there is to go by, so this is refused too.
            "a field with its name": [
               "base",
               `${OWN} strict is upper(k) }\nrun: mine -> { group_by: strict }`,
            ],
         }),
      ).toEqual({
         "over the same table": "live",
         "a source of its own": "live",
         "a comment that names one": "live",
         "a field with its name": "load-table-unbuilt",
      });
   });

   // docs/freshness.md, 2.1: `a` declares the stored source, `b` extends it,
   // and `c` imports only `b`, so it has no source by the stored one's name.
   const through = (fallback: string): Record<string, string> => {
      const keys = `freshness.window="1d" freshness.fallback="${fallback}"`;
      return {
         "a.malloy": `source: raw is warehouse.table('ev') extend { primary_key: id }
#(materialize) ${keys}
source: s is warehouse.table('ev') extend { primary_key: id; measure: n is count() }
#(materialize) ${keys}
source: sq is warehouse.table('ev') -> { group_by: k; aggregate: c is count() }
source: sv is warehouse.table('ev') extend {
  primary_key: id
  #(materialize) ${keys}
  view: v is { group_by: k; aggregate: c is count() }
}
`,
         "b.malloy": `import "a.malloy"
source: x is s extend { where: id > 0 }
source: xq is sq extend { where: c > 0 }
source: xj is raw extend { join_one: j is s on id = j.id }
source: xr is s -> { group_by: k; aggregate: c is count() }
source: xv is sv extend { where: id > 0 }
source: plain is raw extend { where: id > 0 }
`,
         "c.malloy": `import "b.malloy"
source: y is x extend { except: amount }
source: yq is xq extend { dimension: up is upper(k) }
source: yj is xj extend { where: id > 0 }
source: y_rows is y -> { group_by: id }
source: yr is xr extend { where: c > 0 }
source: yjj is plain extend { join_one: j is x on id = j.id }
source: yv is xv extend { dimension: up is upper(k) }
source: mine is plain extend { dimension: up is upper(k) }
`,
         "d.malloy": `import "c.malloy"
source: z is y extend { where: id > 1 }
source: zq is yq extend { where: c > 0 }
`,
      };
   };
   const THROUGH: Record<string, string> = {
      "an extension": "y -> { aggregate: n }",
      "an extension of a query-shaped one": "yq -> { group_by: up }",
      "what it imports": "x -> { aggregate: n }",
      "a join": "yj -> { group_by: j.k }",
      "a query over an extension": "y_rows -> { select: id }",
      "an extension of a query over it": "yr -> { select: k }",
      "a join to what it imports": "yjj -> { group_by: j.k }",
      "an extension the query writes":
         "y extend { where: id > 1 } -> { group_by: id }",
      "an extension the query declares":
         "source: z is y extend { where: id > 1 }\nrun: z -> { aggregate: n }",
   };
   const NOT_THROUGH: Record<string, string> = {
      "a source over the same table": "mine -> { group_by: up }",
   };

   /** What answers each query of `c.malloy`. */
   async function throughFiles(
      queries: Record<string, string>,
      file = "c.malloy",
   ): Promise<Record<string, string>> {
      const out: Record<string, string> = {};
      for (const [shape, query] of Object.entries(queries)) {
         try {
            const served = await (await heldModel(await pkg(), file))!.runQuery(
               unrecordedAudit(),
               {
                  query: query.includes("run:") ? query : `run: ${query}`,
               },
            );
            out[shape] = served.servedFrom ?? "live";
         } catch (error) {
            if (!(error instanceof SourceRefusedError)) throw error;
            // `c.malloy` has no source by the name of either stored one.
            expect(error.sourceName).not.toBe("s");
            expect(error.sourceName).not.toBe("sq");
            expect(error.message).not.toMatch(/`sq?`/);
            out[shape] = error.finding.code;
         }
      }
      return out;
   }
   const each = (queries: Record<string, string>, answer: string) =>
      Object.fromEntries(Object.keys(queries).map((shape) => [shape, answer]));

   /** What the package warns of so. */
   const warned = async () =>
      ((await pkg()).getPackageMetadata().warnings ?? [])
         .filter(({ code }) => code === REFUSE_THROUGH_FILES_CODE)
         .flatMap(({ model, message }) =>
            [...message!.matchAll(/`([^`]+)`/g)]
               .slice(1)
               .map(([, name]) => `${model} ${name}`),
         );

   it("is refused through a file that does not import the one that declares it, and answered from its table once built", async () => {
      await load("refuse", through("refuse"));
      expect(await warned()).toEqual(
         expect.arrayContaining(["c.malloy y", "c.malloy yq", "d.malloy z"]),
      );
      expect(await warned()).not.toContain("c.malloy mine");
      expect(await throughFiles(THROUGH)).toEqual(
         each(THROUGH, "load-table-unbuilt"),
      );
      expect(await throughFiles(NOT_THROUGH)).toEqual(
         each(NOT_THROUGH, "live"),
      );
      await build();
      expect(await throughFiles(THROUGH)).toEqual({
         ...each(THROUGH, "database"),
         // As in a file that imports it: a good table does not answer a
         // source that the query declares.
         "an extension the query declares": "live",
      });
      setSystemTime(new Date(Date.now() + 3 * 86_400_000));
      expect(await throughFiles(THROUGH)).toEqual(
         each(THROUGH, "load-table-expired"),
      );
      expect(await throughFiles(NOT_THROUGH)).toEqual(
         each(NOT_THROUGH, "live"),
      );
   }, 120_000);

   it("is refused one file further", async () => {
      const FURTHER = {
         "an extension": "z -> { aggregate: n }",
         "an extension of a query-shaped one": "zq -> { group_by: k }",
      };
      await load("refuse", through("refuse"));
      expect(await throughFiles(FURTHER, "d.malloy")).toEqual(
         each(FURTHER, "load-table-unbuilt"),
      );
      await build();
      expect(await throughFiles(FURTHER, "d.malloy")).toEqual(
         each(FURTHER, "database"),
      );
   }, 120_000);

   it("answers live through such a file under a live fallback", async () => {
      await load("live", through("live"));
      expect(await warned()).toEqual([]);
      expect(await throughFiles(THROUGH)).toEqual(each(THROUGH, "live"));
      await build();
      setSystemTime(new Date(Date.now() + 3 * 86_400_000));
      expect(await throughFiles(THROUGH)).toEqual(each(THROUGH, "live"));
   }, 120_000);
});
