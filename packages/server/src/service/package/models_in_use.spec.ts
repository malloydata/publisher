// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   FILES as OWN_LOCK,
   MANIFEST as OWN_LOCK_MANIFEST,
} from "../../../tests/fixtures/own-lock-inherited-filter/files";
import {
   answerTo,
   type Caller,
   everyQuery,
} from "../../test_helpers/every_query";
import { heldPackage, savedPackage } from "../../test_helpers/held_package";
import type { FilterParams } from "../governance/filter";
import { withModel, withModels } from "./load_package";
import type { Package } from "./package";
import type { BindingToServe, VersionToServe } from "./version_to_serve";

const EXAMPLES = path.resolve(import.meta.dir, "../../../../../examples");
const FIXTURES = path.resolve(import.meta.dir, "../../../tests/fixtures");

let root: string;
beforeAll(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "models-in-use-")),
   );
});
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

function written(name: string, files: Record<string, string>): string {
   const folder = path.join(root, name);
   for (const [file, text] of Object.entries({
      "publisher.json": JSON.stringify({ name, version: "1.0.0" }),
      ...files,
   })) {
      fs.mkdirSync(path.dirname(path.join(folder, file)), { recursive: true });
      fs.writeFileSync(path.join(folder, file), text);
   }
   return folder;
}

function copied(from: string): string {
   const folder = path.join(root, path.basename(from));
   fs.cpSync(from, folder, { recursive: true });
   return folder;
}

/** `version`, noting each file that is read; with `whole`, as saves that do not say what a query needs. */
function watched(version: VersionToServe, read: Set<string>, whole: boolean) {
   const bindings = new WeakMap<BindingToServe, BindingToServe>();
   const over = (binding: BindingToServe): BindingToServe => ({
      ...binding,
      use: (paths, run) => {
         for (const each of paths) read.add(each);
         return binding.use(paths, (models) =>
            run(
               whole
                  ? models.map(({ needsImports: _, compiled, ...model }) => ({
                       ...model,
                       compiled: { ...compiled, governsAccess: true },
                    }))
                  : models,
            ),
         );
      },
   });
   return Object.create(version, {
      binding: {
         get: () => {
            const { binding } = version;
            if (!bindings.has(binding)) bindings.set(binding, over(binding));
            return bindings.get(binding);
         },
      },
   }) as VersionToServe;
}

interface Asked {
   givens?: Caller;
   filterParams?: FilterParams;
}

/** Every query of a caller, and those that put a field of the caller's where a rule reads the author's. */
function asked(model: Parameters<typeof everyQuery>[0]): string[] {
   const infos = (model.getSourceInfos(true) ?? []) as {
      name: string;
      schema: { fields: { name: string; kind: string }[] };
   }[];
   return [
      ...everyQuery(model),
      ...infos.flatMap(({ name, schema }) => [
         `run: ${name} extend { where: 1 = 1 } -> { aggregate: rows_ is count() }`,
         ...schema.fields.flatMap(({ name: field, kind }) =>
            kind === "dimension"
               ? [
                    `run: ${name} extend { where: \`${field}\` is not null } -> { aggregate: rows_ is count() }`,
                    `run: ${name} extend { except: \`${field}\` } extend { dimension: \`${field}\` is null } -> { aggregate: rows_ is count() }`,
                 ]
               : [],
         ),
      ]),
   ];
}

/** Without the last digits of a sum, which vary with the threads that add it up. */
const rounded = (answer: unknown): unknown =>
   JSON.parse(
      JSON.stringify(answer).replace(/-?\d+\.\d{6,}/g, (digits) =>
         String(Number(Number(digits).toPrecision(9))),
      ),
   );

/** What each caller in `callers` is answered of each file, and which files that read. */
async function answersOf(pkg: Package, read: Set<string>, callers: Asked[]) {
   const answers: Record<string, unknown> = {};
   const files: Record<string, string[]> = {};
   const listed = await pkg.listModels();
   expect(listed.flatMap(({ error }) => error ?? [])).toEqual([]);
   for (const modelPath of pkg.getModelPaths()) {
      const queries = await withModel(pkg, modelPath, (model) => asked(model!));
      read.clear();
      for (const query of queries) {
         for (const [i, { givens, filterParams }] of callers.entries()) {
            const answer = await withModel(pkg, modelPath, (model) =>
               answerTo(model!, query, givens, filterParams),
            );
            answers[`${modelPath} ${i}: ${query}`] = rounded(answer);
         }
      }
      files[modelPath] = [...read].sort();
   }
   return { answers, files };
}

/** The answers with the imports read when needed, once they are the same as with all of them read. */
async function compared(folder: string, callers: Asked[] = [{}]) {
   const { directory, record } = await savedPackage(folder);
   const run = async (all: boolean) => {
      const read = new Set<string>();
      const { pkg } = await heldPackage(folder, directory, record, Infinity, {
         through: (version) => watched(version, read, all),
      });
      const answered = await answersOf(pkg, read, callers);
      await pkg.releaseConnections();
      return answered;
   };
   const all = await run(true);
   const some = await run(false);
   expect(Object.keys(some.answers).length).toBeGreaterThan(0);
   expect(some.answers).toEqual(all.answers);
   return { ...some, allFiles: all.files };
}

const refusedOf = (answers: Record<string, unknown>, file: string) =>
   Object.entries(answers).filter(
      ([query, answer]) =>
         query.startsWith(`${file} `) &&
         "refused" in (answer as Record<string, unknown>),
   );

const TABLE = `duckdb.sql("""
   select * from (values (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c')) as t(id, org, val)
""")`;

/** Files that reach the source of rule.malloy, which alone holds the rule, and import the given that it reads. */
const reaching = (given = "") => ({
   "mid.malloy": `##! experimental.givens
import { ruled${given && `, ${given}`} } from "rule.malloy"
source: mid is ruled extend { dimension: twice is id * 2 }
`,
   // The rule is two imports away, and the file does not name its source.
   "far.malloy": `##! experimental.givens
import { mid } from "mid.malloy"
${given && `import { ${given} } from "rule.malloy"`}
source: far is mid extend { measure: most is id.max() }
`,
   "joined.malloy": `##! experimental.givens
import { ruled${given && `, ${given}`} } from "rule.malloy"
source: plain is duckdb.sql("select 1 as key") extend {
   join_one: ruled on ruled.id = key
   measure: rows_in is count()
}
`,
   "in_a_view.malloy": `##! experimental.givens
import { ruled${given && `, ${given}`} } from "rule.malloy"
source: plain is duckdb.sql("select 1 as key") extend {
   view: over_ruled is {
      extend: { join_one: ruled on ruled.id = key }
      group_by: ruled.id
   }
}
`,
   "renamed.malloy": `##! experimental.givens
import { other is ruled${given && `, ${given}`} } from "rule.malloy"
export { other }
`,
   "queried.malloy": `##! experimental.givens
import { ruled${given && `, ${given}`} } from "rule.malloy"
source: queried is ruled -> { group_by: org } extend { measure: rows_in is count() }
`,
});
const REACHING = Object.keys(reaching());

const RULES: Record<
   string,
   { rule: string; given?: string; callers: Asked[] }
> = {
   authorize: {
      given: "ROLE",
      rule: `given: ROLE :: string
#(authorize) $ROLE = 'one'
source: ruled is ${TABLE}`,
      callers: [{}, { givens: { ROLE: "one" } }, { givens: { ROLE: "two" } }],
   },
   access_filter: {
      given: "ORG",
      rule: `given: ORG :: number
#(access_filter) org = $ORG
source: ruled is ${TABLE}`,
      callers: [{}, { givens: { ORG: 1 } }],
   },
   carries: {
      rule: `#(carries) ["none"]
source: ruled is ${TABLE} include {
   public: id, org
   #(classification) "phi.direct_identifier"
   internal: val
}`,
      callers: [{}],
   },
   filter: {
      rule: `#(filter) dimension=org type=equal
source: ruled is ${TABLE}`,
      callers: [{}, { filterParams: { org: "1" } }],
   },
   where: {
      rule: `source: ruled is ${TABLE} extend { where: org = 1 }`,
      callers: [{}],
   },
};

describe("the files that a model imports", () => {
   it("are not read for a query of a model that holds no rule", async () => {
      const folder = written("no-rule", {
         ...reaching(),
         "rule.malloy": `source: ruled is ${TABLE}`,
         "notebook.malloynb": `>>>malloy
import { ruled } from "rule.malloy"

>>>malloy
run: ruled -> { aggregate: rows_ is count() }
`,
      });
      const { files, allFiles } = await compared(folder);
      for (const file of [...REACHING, "notebook.malloynb"]) {
         expect(files[file]).toEqual([file]);
         expect(allFiles[file]).toContain("rule.malloy");
      }
   }, 200_000);

   it.each(Object.keys(RULES))(
      "are read where a rule stands in one of them alone: %s",
      async (name) => {
         const { rule, given, callers } = RULES[name];
         const folder = written(name.replaceAll(" ", "-"), {
            ...reaching(given),
            "rule.malloy": `##! experimental { givens access_modifiers }\n${rule}\n`,
         });
         const { files, answers } = await compared(folder, callers);
         for (const file of REACHING) {
            expect(files[file]).toContain("rule.malloy");
         }
         // What the comparison is over: the rule does refuse.
         expect(refusedOf(answers, "far.malloy").length).toBeGreaterThan(0);
      },
      200_000,
   );

   it("are read where the version does not say which files read a stored table", async () => {
      const folder = written("unplanned", {
         "a.malloy": `source: a is ${TABLE}`,
         "b.malloy": `import { a } from "a.malloy"\nsource: b is a extend {}`,
      });
      const { directory, record } = await savedPackage(folder);
      for (const [stored, files] of [
         [record.current.compiled!.version.storedTables, ["b.malloy"]],
         [undefined, ["a.malloy", "b.malloy"]],
         [{ failed: "no plan" }, ["a.malloy", "b.malloy"]],
      ] as const) {
         const read = new Set<string>();
         const { pkg } = await heldPackage(folder, directory, record, 0, {
            through: (version) =>
               Object.create(watched(version, read, false), {
                  stored: { value: stored },
               }) as VersionToServe,
         });
         read.clear();
         await withModel(pkg, "b.malloy", (model) => model);
         expect([...read].sort()).toEqual([...files]);
         await pkg.releaseConnections();
      }
   });

   it("are in use with several models that are read together", async () => {
      const folder = written("together", {
         "a.malloy": `source: a is ${TABLE}`,
         "b.malloy": `import { a } from "a.malloy"\nsource: b is a extend {}`,
      });
      const { directory, record } = await savedPackage(folder);
      const { pkg } = await heldPackage(folder, directory, record, 0);
      const text = await withModels(pkg, ["b.malloy"], () =>
         pkg.modelsInUse!.inUse("a.malloy")!.getCompiledSourceText(),
      );
      expect(text).toContain("source: a is");
      await pkg.releaseConnections();
   });
});

describe("a query is answered as with all imports read", () => {
   it.each<[string, Asked[]]>([
      ["storefront", [{}]],
      ["html-data-app", [{}]],
      ["governed-analytics", [{}, { givens: { TENANTS: ["acme"] } }]],
      [
         "clinical-records",
         [
            {},
            {
               givens: {
                  ROLES: ["clinical", "billing", "quality", "researcher"],
                  ORGANIZATIONS: ["e002090d-4e92-300e-b41e-7d1f21dee4c6"],
                  ATTRIBUTES: ["dua-signed"],
               },
            },
         ],
      ],
   ])(
      "of the example %s",
      async (name, callers) => {
         await compared(copied(path.join(EXAMPLES, name)), callers);
      },
      900_000,
   );

   it.each<[string, Asked[]]>([
      ["authorize-compile", [{}, { givens: { ROLE: "analyst" } }]],
      ["curated-compile-errors-gated", [{}]],
      [
         "deprecated-filter-givens",
         [{}, { filterParams: { status: "active" } }],
      ],
      ["filter-binding-guard", [{}, { givens: { GROUPS: [1] } }]],
      ["inherited-where-import", [{}]],
      ["patch-regate-test", [{}]],
      ["query-givens", [{}, { givens: { role: "admin" } }]],
   ])(
      "of the governed fixture %s",
      async (name, callers) => {
         await compared(copied(path.join(FIXTURES, name)), callers);
      },
      200_000,
   );

   it("of a filter whose field is defined again, under locks", async () => {
      const folder = written("own-lock-inherited-filter", {
         "publisher.json": JSON.stringify(OWN_LOCK_MANIFEST),
         ...OWN_LOCK,
      });
      await compared(folder, [
         {},
         { givens: { GROUPS: [1], ROLE: "analyst", VALS: ["a", "b"] } },
      ]);
   }, 200_000);
});
