// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Access rules decide the same over a saved model as over a fresh compile of
 * its files: the same model, and the same gates, load warnings and refusals, the
 * same published names, and for every source, caller and way to ask, the same
 * rows, access summary and SQL, or the same error.
 *
 * Each package loads twice: once as it is, and once with every model that the
 * load worker answered taken from its save, compiled over the saves of its
 * imports and read back from disk (`withModelsFromSaves`). Every model of the
 * second is compared with one compiled in this process (`modelFromFile`) under the
 * first load's policy, so nothing written decides what is expected. The kinds
 * of rule are listed in {@link RULE_KINDS}, and one no package shows fails
 * the spec.
 *
 * Not here: stored tables that answer for a restored model, and the routes
 * that name a view rather than send its text.
 */

import type { GivenValue } from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   afterAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import {
   GATE_WALK_PACKAGES,
   GIVENS_FLAG,
   inlineRows,
} from "../../test_helpers/gate_shape_fixtures";
import {
   answerTo,
   type Caller,
   everyQuery,
   plain,
   refusal,
} from "../../test_helpers/every_query";
import { withModelsFromSaves } from "../../test_helpers/models_from_saves";
import { withSteadyNames } from "../../test_helpers/steady_names";
import { graphDifference } from "../compile/saves/object_graph";
import { SaveStore } from "../compile/saves/save_store";
import {
   createTempModel,
   loadTempPackage,
   usePackageLoadPool,
} from "../../test_helpers/temp_package";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { Model } from "../package/model";
import { modelFromFile } from "../../test_helpers/model_from_file";
import { packageFromFolder } from "../package/load_package";
import type { FilterParams } from "./filter";

setDefaultTimeout(300_000);

const ACCOUNTS = inlineRows(
   "select * from (values (1, 'o1', 'east', 10), (2, 'o2', 'west', 20), (3, 'o1', 'west', 30)) as t(id, org_id, region, amount)",
);
const OWNERS = inlineRows(
   "select * from (values (1, 'ann'), (2, 'bob'), (3, 'ann')) as t(account_id, owner)",
);

const PEOPLE = inlineRows(
   "select * from (values (1, 's1', [{'sku': 's1'}, {'sku': 's2'}]), (2, 's2', [{'sku': 's2'}])) as t(id, ssn, items)",
);

interface RulePackage {
   name: string;
   files: Record<string, string>;
   /** Queries to ask beside those made from each model that can compile them. */
   asks?: string[];
   /** Values to ask every query with as well, for `#(filter)`. */
   filterParams?: FilterParams;
}

/** The kinds the shared gate packages do not show. */
const MORE_PACKAGES: RulePackage[] = [
   {
      name: "every term and every way to replace a rule",
      files: {
         "m.malloy": `${GIVENS_FLAG}
#(secure)
given: ROLES :: string[]
#(secure)
given: ROLE :: string
#(secure)
given: ORGS :: string[]
#(secure)
given: REGION :: string
#(secure)
given: OWNER :: string

source: open is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) false
source: closed is ${ACCOUNTS} extend { measure: n is count() }

source: closed_child is closed extend { }

#(authorize) 'admin' = $ROLE
source: scalar_lock is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) 'admin' in $ROLES and 'staff' = $ROLE
source: two_terms is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) 'admin' in $ROLES
#(authorize) 'staff' = $ROLE
source: two_notes is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) true
source: reopened is scalar_lock extend { }

#(access_filter) region = $REGION and org_id in $ORGS
source: two_columns is ${ACCOUNTS} extend {
   measure: n is count(), total is amount.sum()
}

source: two_columns_viewed is two_columns extend {
   view: by_region is { group_by: region; aggregate: n, total; order_by: region }
}

source: two_columns_renamed is two_columns extend { rename: area is region }

source: two_columns_narrowed is two_columns extend { except: org_id }

source: owners is ${OWNERS} extend { primary_key: account_id }

#(access_filter) owners.owner = $OWNER
source: through_join is ${ACCOUNTS} extend {
   join_one: owners on id = owners.account_id
   measure: n is count()
}

source: through_join_child is through_join -> { group_by: region; aggregate: n }

query: filtered_query is two_columns_viewed -> by_region
query: locked_query is scalar_lock -> { aggregate: n }
`,
      },
   },
   {
      name: "a curated package with a report and a notebook",
      files: {
         "rules.malloy": `${GIVENS_FLAG}
#(secure)
given: ORGS :: string[]
#(secure)
given: ROLES :: string[]

#(access_filter) org_id in $ORGS
source: scoped is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) 'admin' in $ROLES
source: hidden is scoped extend { }
`,
         "index.malloy": `import { scoped, hidden, ORGS, ROLES } from "rules.malloy"
export { scoped, ORGS }
`,
         "board.malloy": `## artifact { layout="grid" tiles=["scoped -> { aggregate: n }"] }
import { scoped, ORGS } from "rules.malloy"
`,
         "book.malloynb": `>>>malloy
import { scoped, ORGS } from "rules.malloy"
>>>malloy
#(access_filter) region in $ORGS
source: in_cell is ${ACCOUNTS}
>>>malloy
run: scoped -> { aggregate: n }
`,
      },
   },
   {
      name: "classes, a list of what a source may carry, and a join inside an array",
      files: {
         "m.malloy": `##! experimental { array_queries givens access_modifiers }
source: people is ${PEOPLE} extend {
   #(classification) "pii"
   dimension: social is ssn
   #(classification) "none"
   dimension: pid is id
}
#(carries) ["none"]
source: carried is people include { internal: *; public: pid } extend {
   #(classification) "none"
   measure: n is count()
}
source: plain_rows is ${PEOPLE}
`,
      },
      asks: [
         "run: carried extend { dimension: x is social } -> { group_by: x }",
         "run: plain_rows -> { select: id, s is items -> { extend: { join_one: p is people on sku = p.ssn } aggregate: x is p.pid.max() } }",
      ],
   },
   {
      name: "the deprecated filters",
      files: {
         "m.malloy": `#(filter) name=Organization dimension=org_id type=equal implicit required
#(filter) name=Region dimension=region type=in
source: filtered is ${ACCOUNTS} extend { measure: n is count() }
source: filtered_child is filtered extend { }
`,
      },
      filterParams: { Organization: "o1", Region: ["east"] },
   },
   {
      name: "rules that reach one file by three imports",
      files: {
         "base.malloy": `${GIVENS_FLAG}
#(secure)
given: ORGS :: string[]
#(secure)
given: ROLES :: string[]

#(access_filter) org_id in $ORGS
source: rows_ is ${ACCOUNTS} extend { measure: n is count() }

#(authorize) 'admin' in $ROLES
source: locked is ${ACCOUNTS} extend { measure: n is count() }
`,
         "mart.malloy": `import "base.malloy"
source: child is rows_ extend { }
source: child_with_more is rows_ extend { dimension: loud is upper(region) }
source: locked_child is locked extend { }
source: joined is rows_ extend { join_one: locked on id = locked.id }
source: joiner is child extend { join_one: rows_ on id = rows_.id }
source: derived is child -> { group_by: region; aggregate: n }
`,
         "other.malloy": `import "base.malloy"
source: other is locked extend { join_one: rows_ on id = rows_.id }
source: narrow is rows_ extend { except: org_id }
source: renamed is rows_ extend { rename: owner_org is org_id }
`,
         "index.malloy": `import "base.malloy"
import "mart.malloy"
import "other.malloy"
source: both is child extend { join_one: other on id = other.id }
source: top is rows_ extend { join_one: child on id = child.id }
#(access_filter) region in $ORGS
source: replaced is child extend { }
query: asked is child -> { aggregate: n }
export { child, narrow, renamed, rows_, ORGS, ROLES, both, top, replaced, joiner, joined, locked_child }
`,
         "top.malloy": `import { child, narrow, renamed, rows_, ORGS, ROLES } from "index.malloy"
import { locked_child } from "mart.malloy"
source: again is child extend { join_one: rows_ on id = rows_.id }
source: again_locked is locked_child extend { join_one: narrow on id = narrow.id }
`,
      },
   },
];

/** Packages whose rules the load refuses, one file each. */
const REFUSED: Record<string, string> = {
   "a rule on a query": `source: s is ${ACCOUNTS}
#(authorize) 'a' = $ROLE
query: q is s -> { aggregate: n is count() }`,
   "a rule written as a string": `#(authorize) "'a' = $ROLE"
source: s is ${ACCOUNTS}`,
   "a rule over an unknown given": `#(authorize) 'a' = $MISSING
source: s is ${ACCOUNTS}`,
   "a row filter over an unknown column": `#(access_filter) missing = $ROLE
source: s is ${ACCOUNTS}`,
   "a given with a default": `given: OPEN :: string is 'a'
#(authorize) 'a' = $OPEN
source: s is ${ACCOUNTS}`,
   "SQL text over a gated source": `#(authorize) 'a' = $ROLE
source: s is ${ACCOUNTS}
source: e is duckdb.sql("""select * from (%{ s -> { select: * } })""")`,
};

const PACKAGES: RulePackage[] = [
   // No load takes the package of SQL text over a gated source: see REFUSED.
   ...GATE_WALK_PACKAGES.filter(({ name }) => name !== "sql embeds gated").map(
      ({ name, files }) => ({ name, files: files() }),
   ),
   ...MORE_PACKAGES,
];

/**
 * No givens; then each word and small number of the package's files alone in
 * every given, and beside every role; then all of them at once.
 */
function callersOf(model: Model, files: Record<string, string>): Caller[] {
   const text = Object.values(files).join("\n");
   const words = [
      ...new Set([...text.matchAll(/'(\w{1,12})'/g)].map((m) => m[1]!)),
   ];
   const givens = model.getGivens();
   const caller = (only: string | undefined, everyRole: boolean): Caller =>
      Object.fromEntries(
         givens.map(({ name, type }) => {
            const pool: GivenValue[] = /number/.test(type ?? "")
               ? [1, 2]
               : words;
            const one = /number/.test(type ?? "")
               ? words.indexOf(only ?? "") % 2 === 0
                  ? 1
                  : 2
               : (only ?? words[0] ?? "");
            const list = /\[\]|array/.test(type ?? "");
            const all = only === undefined || (everyRole && name === "ROLES");
            return [name!, list ? (all ? pool : [one]) : one];
         }),
      );
   return [
      {},
      caller(undefined, true),
      ...words.flatMap((w) => [caller(w, false), caller(w, true)]),
   ];
}

/** What the load decided about each source, before any caller asks. */
function loaded(model: Model): unknown {
   const names = (model.getSources(true) ?? []).map((s) => s.name!);
   return plain({
      published: model.getSources()?.map((s) => s.name),
      warnings: model.gateLoadWarnings(),
      findings: model.annotationNearMisses(),
      sources: model.getSources(true),
      queries: model.getQueries(),
      givens: model.getGivens(),
      gates: names.map((name) => [
         name,
         model.getAuthorize(name),
         model.getAccessFilter(name),
         model.getFilters(name),
      ]),
   });
}

/** What the packages must show between them, each by what gives it away. */
const RULE_KINDS: Record<string, (seen: Seen) => boolean> = {
   "admits a caller": ({ answers }) => /"decision":"admitted"/.test(answers),
   "filters rows": ({ answers }) => /"decision":"filtered"/.test(answers),
   "denies a caller": ({ answers }) => /AccessDeniedError/.test(answers),
   "hides a source": ({ answers }) =>
      /"name":"NotQueryableError"/.test(answers),
   "classifies what is read": ({ answers }) =>
      /"classifications":\["pii"\]/.test(answers),
   "carries no more than its list": ({ answers }) =>
      /classified pii, not on the list/.test(answers),
   "refuses a join inside an array": ({ answers }) =>
      /joins a source inside a query on an array/.test(answers),
   "requires a filter's value": ({ answers }) =>
      /Required filter .{0,99} was not provided/.test(answers),
   "warns at load": ({ loads }) => /"warnings":\[\{/.test(loads),
   "denies everyone": ({ loads }) => /"closed",\["false"\]/.test(loads),
   "is taken off": ({ loads }) => /"reopened",\["true"\]/.test(loads),
};
interface Seen {
   loads: string;
   answers: string;
}

describe("access rules over a saved model", () => {
   usePackageLoadPool();
   const seen: Seen = { loads: "", answers: "" };
   let compared = 0;
   const cleanups: (() => Promise<void>)[] = [];
   const loadPackage = PackageLoadPool.prototype.loadPackage;
   const hydrated = spyOn(Model, "fromSerialized");
   /** Whether a load is served from saves, in which folder if not its own, and its models. */
   let writes = false;
   let folder: string | undefined;
   type Loaded = Awaited<ReturnType<typeof loadPackage>>["models"];
   let written: Loaded = [];
   let readBack: Loaded = [];
   const spy = spyOn(
      PackageLoadPool.prototype,
      "loadPackage",
   ).mockImplementation(async function (this: PackageLoadPool, request) {
      const outcome = await loadPackage.call(this, request);
      if (!writes) return outcome;
      written = outcome.models;
      const served = await withModelsFromSaves(outcome, request, folder);
      readBack = served.models;
      return served;
   });
   const whileWriting = async <T>(
      load: () => Promise<T>,
      saves?: string,
   ): Promise<T> => {
      writes = true;
      folder = saves;
      written = [];
      readBack = [];
      try {
         return await load();
      } finally {
         writes = false;
      }
   };
   afterAll(async () => {
      spy.mockRestore();
      hydrated.mockRestore();
      for (const cleanup of cleanups) await cleanup();
   });

   const decidesTheSame = async (
      { files, asks = [], filterParams }: RulePackage,
      saves?: string,
   ): Promise<void> => {
      hydrated.mockClear();
      const { pkg, dir, malloyConfig, cleanup } = await loadTempPackage(files);
      cleanups.push(cleanup);
      const own = [...hydrated.mock.calls];
      const restoredPkg = await whileWriting(
         () =>
            packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: dir,
               connections: malloyConfig,
            }),
         saves,
      );
      cleanups.unshift(() => restoredPkg.releaseConnections());
      expect(written.length).toBeGreaterThan(0);
      expect(plain(restoredPkg.getPackageMetadata())).toEqual(
         plain(pkg.getPackageMetadata()),
      );
      for (const { modelPath: path, modelDef, notebookCells } of written) {
         const restored = restoredPkg.getModel(path)!;
         const difference = graphDifference(
            withSteadyNames(modelDef),
            withSteadyNames(restored.getModelDef()),
         );
         expect({ path, difference }).toEqual({
            path,
            difference: undefined,
         });
         const cells = readBack.find(
            ({ modelPath }) => modelPath === path,
         )?.notebookCells;
         expect({
            path,
            cells: graphDifference(
               withSteadyNames(notebookCells),
               withSteadyNames(cells),
            ),
         }).toEqual({ path, cells: undefined });
         const [, , config, , { policy }] = own.find(
            ([, , , data]) => data.modelPath === path,
         )!;
         const fresh = await modelFromFile({
            packageName: "pkg",
            packagePath: dir,
            modelPath: path,
            connections: config,
            policy,
         });
         const load = loaded(fresh);
         expect({ path, load: loaded(restored) }).toEqual({ path, load });
         seen.loads += JSON.stringify(load);
         const queries = [...everyQuery(fresh), ...asks];
         for (const givens of callersOf(fresh, files)) {
            for (const values of filterParams ? [{}, filterParams] : [{}]) {
               for (const query of queries) {
                  const asked = { path, query, givens, values };
                  const expected = await answerTo(fresh, query, givens, values);
                  expect({
                     ...asked,
                     answer: await answerTo(restored, query, givens, values),
                  }).toEqual({ ...asked, answer: expected });
                  seen.answers += JSON.stringify(expected);
                  compared++;
               }
            }
         }
      }
   };

   for (const rules of PACKAGES) {
      it(`decide as a fresh compile does: ${rules.name}`, () =>
         decidesTheSame(rules));
   }

   it("follow each version's own rules, where versions share their saves", async () => {
      const saves = fs.mkdtempSync(path.join(os.tmpdir(), "shared-saves-"));
      cleanups.push(() => fs.promises.rm(saves, { recursive: true }));
      const version = (rule: string): RulePackage => ({
         name: rule,
         files: {
            "base.malloy": `${GIVENS_FLAG}
#(secure)
given: ORGS :: string[]
#(secure)
given: ROLES :: string[]
${rule}
source: rows_ is ${ACCOUNTS} extend { measure: n is count() }
`,
            "mart.malloy": `import "base.malloy"
source: child is rows_ extend { }
`,
            "top.malloy": `import { child } from "mart.malloy"
source: joined is child extend { join_one: child on id = child.id }
`,
            "apart.malloy": `source: apart is ${ACCOUNTS}`,
         },
      });
      const count = async () => (await new SaveStore(saves).list()).size;
      const first = version("#(access_filter) org_id in $ORGS");
      await decidesTheSame(first, saves);
      expect(await count()).toBe(4);
      await decidesTheSame(version("#(authorize) 'admin' in $ROLES"), saves);
      // All but the file that does not import the rule.
      expect(await count()).toBe(7);
      await decidesTheSame(first, saves);
      expect(await count()).toBe(7);
   });

   for (const [name, text] of Object.entries(REFUSED)) {
      it(`refuses to load what a fresh compile refuses: ${name}`, async () => {
         const files = {
            "m.malloy": `${GIVENS_FLAG}given: ROLE :: string\n${text}\n`,
         };
         const fresh = await createTempModel(files, "m.malloy");
         cleanups.push(fresh.cleanup);
         const { message } = fresh.model.getCompilationError()!;
         const refused = await whileWriting(() => loadTempPackage(files)).then(
            () => undefined,
            (error: unknown) => refusal(error).refused.message,
         );
         expect(written.some((model) => model.compilationError)).toBe(true);
         expect(refused).toBe(refusal(new Error(message)).refused.message);
      });
   }

   it("covers every kind of rule", () => {
      expect(compared).toBeGreaterThan(1000);
      expect(
         Object.keys(RULE_KINDS).filter((kind) => !RULE_KINDS[kind]!(seen)),
      ).toEqual([]);
   });
});
