// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Access rules decide the same over a model that a load serves from its save as over a
 * fresh compile of its file: the same model, and the same gates, load warnings and
 * refusals, the same published names, and for every source, caller and way to ask, the
 * same rows, access summary and SQL, or the same error.
 *
 * Each package loads once, as a server loads one: each file is compiled over the saves of
 * its imports, saved, and read back from disk. Every model it serves is compared with one
 * compiled in this process (`modelFromFile`) under the load's own policy, so nothing
 * written decides what is expected. The kinds of rule are listed in {@link RULE_KINDS},
 * and one no package shows fails the spec.
 *
 * Not here: stored tables that answer for a restored model, and the routes
 * that name a view rather than send its text.
 */

import type { GivenValue } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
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
import { heldServer } from "../../test_helpers/held_server";
import { modelFromFile } from "../../test_helpers/model_from_file";
import { heldModel } from "../../test_helpers/spec_environment";
import { withSteadyNames } from "../../test_helpers/steady_names";
import {
   createTempModel,
   loadTempPackage,
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { SaveStore } from "../compile/saves/save_store";
import { Model } from "../package/model";
import type { Package } from "../package/package";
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

/** The words that a package's files quote. */
const wordsOf = (files: Record<string, string>): string[] => [
   ...new Set(
      [
         ...Object.values(files)
            .join("\n")
            .matchAll(/'(\w{1,12})'/g),
      ].map((m) => m[1]!),
   ),
];

/**
 * How many callers one test asks as. Every caller asks every query of every file, each
 * compiled twice, so one test for all of a package's callers took more than its five
 * minutes on a slow Mac.
 */
const CALLERS_PER_TEST = 2;

/** The callers of {@link callersOf}, by position, in the parts that one test each asks as. */
function callerParts(
   files: Record<string, string>,
): [from: number, to: number][] {
   const callers = 2 + 2 * wordsOf(files).length;
   return Array.from(
      { length: Math.ceil(callers / CALLERS_PER_TEST) },
      (_, part) => [
         part * CALLERS_PER_TEST,
         Math.min((part + 1) * CALLERS_PER_TEST, callers),
      ],
   );
}

/**
 * No givens; then each word and small number of the package's files alone in
 * every given, and beside every role; then all of them at once.
 */
function callersOf(model: Model, files: Record<string, string>): Caller[] {
   const words = wordsOf(files);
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

/** The cells of a notebook, each with the model it runs over. */
const cellsOf = (model: Model) =>
   plain(
      withSteadyNames(
         model["runnableNotebookCells"]?.map(({ type, text, modelDef }) => ({
            type,
            text,
            modelDef,
         })),
      ),
   );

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
   const hydrated = spyOn(Model, "fromSerialized");
   afterAll(async () => {
      hydrated.mockRestore();
      for (const cleanup of cleanups) await cleanup();
   });

   /** A model that a package serves, and one compiled afresh from the same file. */
   interface Pair {
      path: string;
      restored: Model;
      fresh: Model;
   }

   /** Each model that `pkg` serves with a fresh compile of its file, which must be the same model. */
   const sameModels = async (
      { files }: RulePackage,
      { pkg, dir }: { pkg: Package; dir: string },
   ): Promise<Pair[]> => {
      const paths = Object.keys(files).filter((file) =>
         /\.malloy(nb)?$/.test(file),
      );
      expect(paths.length).toBeGreaterThan(0);
      const pairs: Pair[] = [];
      for (const path of paths) {
         const restored = pkg.getModel(path)!;
         const [, , config, , { policy }] = hydrated.mock.calls.find(
            ([, , , data], call) =>
               data.modelPath === path &&
               hydrated.mock.results[call]!.value === restored,
         )!;
         const fresh = await modelFromFile({
            packageName: pkg.getPackageName(),
            packagePath: dir,
            modelPath: path,
            connections: config,
            policy,
         });
         expect({
            path,
            model: withSteadyNames(restored.getModelDef()),
         }).toEqual({ path, model: withSteadyNames(fresh.getModelDef()) });
         expect({ path, cells: cellsOf(restored) }).toEqual({
            path,
            cells: cellsOf(fresh),
         });
         const load = loaded(fresh);
         expect({ path, load: loaded(restored) }).toEqual({ path, load });
         seen.loads += JSON.stringify(load);
         pairs.push({ path, restored, fresh });
      }
      return pairs;
   };

   /** Asks both models of each pair every query, as the callers from `from` up to `to`. */
   const sameAnswers = async (
      { files, asks = [], filterParams }: RulePackage,
      pairs: Pair[],
      [from, to]: [number, number],
   ): Promise<void> => {
      for (const { path, restored, fresh } of pairs) {
         const queries = [...everyQuery(fresh), ...asks];
         const callers = callersOf(fresh, files);
         // The parts leave no caller out.
         expect(callers).toHaveLength(2 + 2 * wordsOf(files).length);
         for (const givens of callers.slice(from, to)) {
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

   /** The tests of one package: that it loads the same models, then a part of its callers each. */
   const decidesTheSame = (
      title: string,
      rules: RulePackage,
      load: () => Promise<{ pkg: Package; dir: string }>,
   ): void => {
      let pairs: Pair[] | undefined;
      it(`${title}: its models`, async () => {
         hydrated.mockClear();
         pairs = await sameModels(rules, await load());
      });
      for (const [from, to] of callerParts(rules.files)) {
         it(`${title}: callers ${from + 1} to ${to}`, async () => {
            await sameAnswers(rules, pairs!, [from, to]);
         });
      }
   };

   for (const rules of PACKAGES) {
      decidesTheSame(
         `decide as a fresh compile does: ${rules.name}`,
         rules,
         async () => {
            const loadedPkg = await loadTempPackage(rules.files);
            cleanups.push(loadedPkg.cleanup);
            return loadedPkg;
         },
      );
   }

   describe("follow each version's own rules, where versions share their saves", () => {
      let stand: Awaited<ReturnType<typeof heldServer>>;
      beforeAll(async () => {
         stand = await heldServer();
         cleanups.push(() => stand.close());
      });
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
      const files = async () =>
         (await new SaveStore(stand.directory).list()).size;
      const load = async (name: string, rules: RulePackage) => {
         const { environment } = stand.server;
         const { dir, cleanup } = writeTempPackage(rules.files, {
            manifest: { name },
         });
         cleanups.push(async () => cleanup());
         await environment.setLiveRoot(name, dir);
         const pkg = (await environment.addPackage(name))!;
         const models = new Map<string, Model | undefined>();
         for (const file of Object.keys(rules.files)) {
            models.set(file, await heldModel(pkg, file));
         }
         pkg.getModel = (file) => models.get(file);
         return { pkg, dir };
      };
      const first = version("#(access_filter) org_id in $ORGS");
      // The saves on disk after each: "two" adds all but the file that does not import the rule.
      for (const [name, rules, saves] of [
         ["one", first, 4],
         ["two", version("#(authorize) 'admin' in $ROLES"), 7],
         ["three", first, 7],
      ] as const) {
         decidesTheSame(name, rules, async () => {
            const held = await load(name, rules);
            expect(await files()).toBe(saves);
            return held;
         });
      }
   });

   for (const [name, text] of Object.entries(REFUSED)) {
      it(`refuses to load what a fresh compile refuses: ${name}`, async () => {
         const files = {
            "m.malloy": `${GIVENS_FLAG}given: ROLE :: string\n${text}\n`,
         };
         const fresh = await createTempModel(files, "m.malloy");
         cleanups.push(fresh.cleanup);
         const { message } = fresh.model.getCompilationError()!;
         const refused = await loadTempPackage(files).then(
            () => undefined,
            (error: unknown) => refusal(error).refused.message,
         );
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
