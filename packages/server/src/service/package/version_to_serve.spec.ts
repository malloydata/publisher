// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ModelRefusedError, ServiceUnavailableError } from "../../errors";
import { answerTo, everyQuery } from "../../test_helpers/every_query";
import { wholeSavesOf } from "../../test_helpers/models_from_saves";
import { makeVersion, servedVersion } from "../../test_helpers/saved_version";
import { ModelsInMemory } from "../compile/saves/models_in_memory";
import { SaveStore } from "../compile/saves/save_store";
import { VersionFiles } from "../compile/saves/version_file";
import { VersionRecord } from "../compile/saves/version_record";
import { toList } from "../compile/saves/version_to_list";
import { toServe } from "../compile/saves/version_to_serve";
import { writeVersionFile } from "../compile/saves/whole_saves";
import { finishFinding } from "../inputs/binding_check";
import { recordVerdicts } from "../inputs/binding_record";
import type { InputState } from "../inputs/checker";
import type { InputContract, VersionContract } from "../inputs/contract";
import { findingsOf, standingOf } from "../inputs/input_state";
import type { LiveChecks } from "../inputs/live_checks";
import { ModelCache } from "../model/model_cache";
import { withModel } from "./load_package";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { Package } from "./package";

const EXAMPLES = path.resolve(import.meta.dir, "../../../../../examples");

let root: string;
beforeAll(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "version-to-serve-")),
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

/** The package in `folder` of the version `record`, whose saves are in `directory`. */
async function heldPackage(
   folder: string,
   directory: string,
   record: VersionRecord,
   maxBytes: number,
   more: Partial<Parameters<typeof Package.ofVersion>[0]> = {},
) {
   const cache = new ModelCache({ maxBytes });
   const pkg = await Package.ofVersion({
      environmentName: "env",
      packageName: path.basename(folder),
      folder,
      ...more,
      connections: () => new MalloyConfig({ connections: {} }),
      version: toServe(
         record,
         new ModelsInMemory(new SaveStore(directory), cache),
         () => async () => {
            throw new Error("Its saves are whole.");
         },
      ),
   });
   return { pkg, cache, record };
}

/** The package in `folder` from its saves, with room for `maxBytes` of models. */
async function served(
   folder: string,
   maxBytes: number,
   more?: Parameters<typeof heldPackage>[4],
) {
   const environmentName = "env";
   const packageName = path.basename(folder);
   const directory = fs.mkdtempSync(path.join(root, "saves-"));
   const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
   const saves = await wholeSavesOf(folder, directory, duckdb);
   await duckdb.close();
   const { listing } = await Package.listVersion({
      environmentName,
      packageName,
      folder,
      ...toList(directory, saves),
   });
   const versions = new VersionFiles(directory);
   const { key } = (await writeVersionFile(versions, {
      ...saves,
      contentHash: "content",
      listing,
   }))!;
   const file = await versions.get(key);
   if (!file.found) throw new Error(file.reason);
   const record = new VersionRecord();
   record.compile({ key, version: file.version });
   return heldPackage(folder, directory, record, maxBytes, more);
}

const loadedFrom = (folder: string, versionId?: string) =>
   packageFromFolder({
      environmentName: "env",
      packageName: path.basename(folder),
      packagePath: folder,
      connections: new Map(),
      versionId,
   });

/** All that a request reads of a package without a query. */
async function shown(pkg: Package): Promise<Record<string, unknown>> {
   const {
      servedRevision: _,
      boundManifestUri: _uri,
      boundManifestDigest: _digest,
      ...operational
   } = pkg.getOperationalFields();
   const models: Record<string, unknown> = {};
   for (const modelPath of pkg.getModelPaths()) {
      models[modelPath] = await withModel(pkg, modelPath, async (model) => ({
         onSurface: model!.isFileOnSurface(),
         read: await (
            modelPath.endsWith(".malloynb")
               ? model!.getNotebook()
               : model!.getModel()
         ).catch((error: Error) => `${error.name}: ${error.message}`),
         text: await pkg.getModelFileText(modelPath),
      }));
   }
   return plain({
      operational,
      package: pkg.getPackageMetadata(),
      listed: await pkg.listModels(),
      entities: pkg.getSurfaceEntities(),
      summary: pkg.materialization().materializationSummary() ?? null,
      models,
   });
}

/**
 * Without the ids that a compile makes up and the last digits of a sum, which vary
 * with the threads that add it up; with the JSON in a text read.
 */
function plain(value: unknown): Record<string, unknown> {
   return JSON.parse(JSON.stringify(value), (_key, held) => {
      if (typeof held === "number") return Number(held.toPrecision(9));
      if (typeof held !== "string") return held;
      if (/^[[{]/.test(held)) {
         try {
            return plain(JSON.parse(held));
         } catch {
            return held;
         }
      }
      return held.replace(/reference_id = \S+ |(?<=loadModel\/)[\w-]+/g, "");
   });
}

/** The answer to every query that a caller can make of each model. */
async function answered(pkg: Package) {
   const answers: Record<string, unknown> = {};
   for (const modelPath of pkg.getModelPaths()) {
      const queries = await withModel(pkg, modelPath, (model) =>
         everyQuery(model!),
      );
      for (const query of queries) {
         answers[`${modelPath}: ${query}`] = await withModel(
            pkg,
            modelPath,
            (model) => answerTo(model!, query),
         );
      }
   }
   return plain(answers);
}

const STORED = {
   "base.malloy": `source: raw is duckdb.table("raw.parquet")

#(materialize)
source: mat is raw extend {
   primary_key: id
   measure: n is count()
}

source: orders is raw extend {
   #(rollup) grain=["category"]
   measure: total is amount.sum()

   #(materialize)
   view: by_cat is { group_by: category; aggregate: t is amount.sum() }
}

#(materialize)
query: top_cat is raw -> { group_by: category; aggregate: m is amount.max() }
`,
   "other.malloy": `import { raw, o is orders, m is mat, top_cat } from "base.malloy"
source: here is o
source: joined is raw extend { join_one: m with id }
`,
};
const RAW =
   "SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)";

/** Each table holds other rows than its source, so an answer says where it is from. */
const TABLES: Record<string, string> = {
   mat: "SELECT * FROM 'raw.parquet' WHERE category = 'a'",
   orders__by_cat__view: "SELECT 'stored view' AS category, 7::BIGINT AS t",
   top_cat__query: "SELECT 'stored query' AS category, 8::INT AS m",
   orders__rollup__category__4fa32cd8:
      "SELECT 'rollup' AS category, 9::HUGEINT AS total__partial",
};

/** What stored tables leave: gates, refused refinements, embeds and an altered column. */
const LEFT = {
   "base.malloy": `##! experimental.givens
given: role :: string, cat :: string
source: raw is duckdb.table("raw.parquet")

#(materialize)
source: mat is raw extend {
   measure: n is count()
}
source: ungated is mat extend {}

#(materialize)
#(authorize) $role = 'one'
source: gated is raw extend { where: id > -1; measure: n is count() }
source: gated_again is gated extend { measure: most is id.max() }

#(materialize)
#(access_filter) category = $cat
source: filtered is raw extend { where: id > -2; measure: n is count() }

#(materialize)
source: seen is filtered extend { measure: most is id.max() }
source: seen_again is seen extend { dimension: twice is id * 2 }

#(materialize)
source: altered is raw extend { where: id > -3; measure: n is count() }

source: ids_of is duckdb.sql("""SELECT id FROM %{ mat -> { select: id } } AS t""")
`,
   "other.malloy": `##! experimental.givens
import { m is mat, seen, gated_again, altered } from "base.malloy"
source: here is seen extend {}
source: of_altered is altered extend { dimension: next is id + 1 }
`,
};
const LEFT_TABLES = {
   mat: "SELECT * FROM 'raw.parquet' WHERE category = 'a'",
   gated: "SELECT * FROM 'raw.parquet' WHERE id = 1",
   filtered: "SELECT * FROM 'raw.parquet' WHERE id < 3",
   altered: "SELECT id::VARCHAR AS id, category, amount FROM 'raw.parquet'",
};

/** Stored tables that the published surface leaves out, or reaches only by a query. */
const HIDDEN = {
   "index.malloy": `import "base.malloy"
export { shown, by_shown }
`,
   "base.malloy": `source: raw is duckdb.table("raw.parquet")
#(materialize)
source: hidden is raw extend { where: id > 0; measure: n is count() }
#(materialize)
source: shown is raw extend { where: id > -1; measure: n is count() }
#(materialize)
query: by_hidden is hidden -> { group_by: category; aggregate: n }
#(materialize)
query: by_shown is shown -> { group_by: category; aggregate: n }
#(materialize)
query: in_place is duckdb.table("raw.parquet") -> { group_by: category }
`,
};
const HIDDEN_TABLES = {
   hidden: "SELECT * FROM 'raw.parquet' WHERE id = 1",
   shown: "SELECT * FROM 'raw.parquet' WHERE id = 2",
   by_hidden__query: "SELECT 'hidden' AS category, 1::BIGINT AS n",
   by_shown__query: "SELECT 'shown' AS category, 2::BIGINT AS n",
   in_place__query: "SELECT 'in place' AS category",
};

/** The tables, as the package in `pkg` reads them. */
async function fill(pkg: Package, tables: Record<string, string>) {
   const duckdb = await pkg
      .getMalloyConfig()
      .connections.lookupConnection("duckdb");
   for (const [name, sql] of Object.entries(tables)) {
      await duckdb.runSQL(`CREATE TABLE ${name}_build_1 AS ${sql}`);
   }
   return duckdb;
}

/** What `read` says of `pkg`, each stored table's address read as its name: they hash the server's settings. */
async function named<T>(pkg: Package, read: (pkg: Package) => Promise<T>) {
   const text = Object.values(pkg.getBuildPlan()?.sources ?? {}).reduce(
      (all, { name, sourceEntityId }) =>
         all.replaceAll(sourceEntityId!, `<${name}>`),
      JSON.stringify(await read(pkg)),
   );
   return JSON.parse(text) as T;
}

/** Each answer in `bound` that is not the one in `live`: what of it differs. */
function changed(
   live: Record<string, unknown>,
   bound: Record<string, unknown>,
) {
   expect(Object.keys(bound)).toEqual(Object.keys(live));
   const parts = (answer: unknown) =>
      typeof answer === "object" ? { ...answer } : { answer };
   return Object.fromEntries(
      Object.entries(bound).flatMap(([query, answer]) => {
         const before = parts(live[query]) as Record<string, unknown>;
         const differs = Object.entries(parts(answer)).filter(
            ([part, value]) => !Bun.deepEquals(value, before[part]),
         );
         return differs.length > 0
            ? [[query, Object.fromEntries(differs)]]
            : [];
      }),
   );
}

describe("a package that keeps no model in memory", () => {
   for (const name of [
      "storefront",
      "governed-analytics",
      "clinical-records",
      "html-data-app",
   ]) {
      it(`shows and answers what the loaded package does: ${name}`, async () => {
         const folder = path.join(root, name);
         fs.cpSync(path.join(EXAMPLES, name), folder, { recursive: true });
         const loaded = await loadedFrom(folder);
         const expected = {
            shown: await shown(loaded),
            answered: await answered(loaded),
         };
         await loaded.releaseConnections();
         for (const maxBytes of [Infinity, 0]) {
            const { pkg, cache } = await served(folder, maxBytes);
            expect(await shown(pkg)).toEqual(expected.shown);
            expect(await answered(pkg)).toEqual(expected.answered);
            if (maxBytes === 0) expect(cache.size.values).toBe(0);
            await pkg.releaseConnections();
         }
      }, 600_000);
   }

   it.each([
      ["stored", STORED, TABLES],
      ["left", LEFT, LEFT_TABLES],
      ["hidden", HIDDEN, HIDDEN_TABLES],
   ])(
      "answers from the bound tables of %p, and as a load does without them",
      async (name, files, tables) => {
         const environment = path.join(root, `bound-${name}`);
         const folder = path.join(environment, name);
         fs.mkdirSync(folder, { recursive: true });
         const duckdb = new DuckDBConnection(
            "duckdb",
            path.join(root, `${name}.duckdb`),
            folder,
         );
         await duckdb.runSQL(
            `COPY (${RAW}) TO '${path.join(folder, "raw.parquet")}'`,
         );
         fs.writeFileSync(
            path.join(folder, "publisher.json"),
            JSON.stringify({ name }),
         );
         const directory = path.join(root, `${name}-saves`);
         const made = await makeVersion({ folder, directory }, files, duckdb);
         const { listing } = await Package.listVersion({
            environmentName: "env",
            packageName: name,
            folder,
            ...toList(directory, made.saves),
         });
         const { record } = await servedVersion(
            { ...made, version: { ...made.version, listing } },
            tables,
         );
         await duckdb.close();

         const loaded = await loadedFrom(folder, "1.0.0");
         const live = await answered(loaded);
         const liveShown = await shown(loaded);
         await loaded.releaseConnections();

         let fromMemory: unknown;
         for (const maxBytes of [Infinity, 0]) {
            const { pkg } = await heldPackage(
               folder,
               directory,
               record,
               maxBytes,
               { versionId: "1.0.0" },
            );
            await fill(pkg, tables);
            const boundShown = await named(pkg, shown);
            const {
               operational,
               package: described,
               summary,
               ...rest
            } = boundShown;
            expect({ ...liveShown, ...rest }).toEqual(liveShown);
            const bound = {
               operational,
               answers: changed(live, await named(pkg, answered)),
               warnings: (described as { warnings?: unknown }).warnings,
               summary,
            };
            if (maxBytes === 0) expect(bound).toEqual(fromMemory as never);
            else expect(bound).toMatchSnapshot();
            fromMemory = bound;
            if (name === "hidden") {
               expect(JSON.stringify(boundShown.summary)).toContain(
                  "persisted query `by_hidden` is materialized, but no source",
               );
            }
            if (name === "left") {
               // What the comparison is over: a warning, and a refinement read through its base.
               expect(JSON.stringify(boundShown.package)).toContain(
                  "served-copy-not-served",
               );
               expect(JSON.stringify(boundShown.summary)).toContain(
                  "read the table of `filtered`",
               );
            }
            // A query that runs keeps the tables that it began with.
            const { binding } = record.current;
            await withModel(pkg, "base.malloy", async (model) => {
               const ask = () => answerTo(model!, "run: mat -> { select: * }");
               const before = await ask();
               record.bind({ tables: {} });
               expect(await ask()).toEqual(before);
            });
            expect(await answered(pkg)).toEqual(live);
            record.bind(binding);
            await pkg.releaseConnections();
         }
      },
      600_000,
   );

   it("shows why a file has no model, and answers from the others", async () => {
      const folder = written("part", {
         "good.malloy": `source: good is duckdb.sql("select 1 as id") extend { view: v is { select: * } }`,
         "broken.malloy": `source: broken is`,
         "unread.malloy": `source: unread is duckdb.table('nowhere.csv')`,
      });
      const { pkg } = await served(folder, 0);
      const errors = Object.fromEntries(
         (await pkg.listModels()).map(({ path, error }) => [path, !!error]),
      );
      expect(errors).toEqual({
         "broken.malloy": true,
         "good.malloy": false,
         "unread.malloy": true,
      });
      const read = (modelPath: string) =>
         withModel(pkg, modelPath, (model) => model!.getModel());
      const broken = await read("broken.malloy").catch((error) => error);
      expect(broken).toBeInstanceOf(ModelRefusedError);
      expect(broken.message).toContain("FILE: broken.malloy\nline 1: ");
      expect(read("unread.malloy")).rejects.toThrow(ServiceUnavailableError);
      expect((await read("good.malloy")).sources).toHaveLength(1);
      await pkg.releaseConnections();
   });

   it("hands no model out", async () => {
      const folder = written("alone", {
         "a.malloy": `source: a is duckdb.sql("select 1 as id")`,
      });
      const { pkg } = await served(folder, Infinity);
      expect(() => pkg.getModel("a.malloy")).toThrow("withModels");
      expect(await withModel(pkg, "none.malloy", (model) => model)).toBe(
         undefined,
      );
      await pkg.releaseConnections();
   });

   describe("whose inputs are refused", () => {
      const TWO = {
         "base.malloy": `source: a is duckdb.table("a.parquet") extend { measure: n is count() }
source: b is duckdb.table("b.parquet") extend { measure: n is count() }
source: joined is b extend { join_one: a on id = a.id }
`,
         "importer.malloy": `import { a } from "base.malloy"`,
      };
      const inputNamed = (handle: string): InputContract => ({
         connectionName: "duckdb",
         handle,
         kind: "table",
         origin: "inferred",
         columns: [{ name: "id", type: "number", nativeType: "INTEGER" }],
         schema: { dialect: "duckdb" },
      });
      const CONTRACT = {
         inputs: ["a.parquet", "b.parquet"].map(inputNamed),
      } as VersionContract;
      const BROKEN = {
         verdict: {
            state: "broken",
            finding: {
               kind: "columns",
               columns: [{ name: "id", expected: "INTEGER", found: "VARCHAR" }],
            },
         },
         checkedAt: new Date(0),
         lastAttempt: new Date(0),
      } as unknown as InputState;
      const BOUND = {
         ...BROKEN,
         verdict: { state: "bound" },
      } as unknown as InputState;

      /** The package, permitted all that it asks; the inputs in `broken` do not stand. */
      async function permitted(name: string, broken: ReadonlySet<string>) {
         const folder = written(name, TWO);
         const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
         for (const file of ["a", "b"]) {
            await duckdb.runSQL(
               `COPY (SELECT 1 AS id) TO '${path.join(folder, `${file}.parquet`)}'`,
            );
         }
         await duckdb.close();
         const permit = async () => ({ permit: {} });
         const standing = () =>
            CONTRACT.inputs.map((input) =>
               standingOf(input, broken.has(input.handle) ? BROKEN : BOUND),
            );
         const checks = {
            permit,
            permitToBuild: permit,
            noteRejected: () => {},
            standing,
            findings: (
               _: unknown,
               readersOf: (input: InputContract) => readonly string[],
            ) =>
               CONTRACT.inputs
                  .filter(({ handle }) => broken.has(handle))
                  .flatMap((input) =>
                     findingsOf(input, readersOf(input), BROKEN),
                  )
                  .map((finding) => ({ finding, at: new Date(0) })),
         } as unknown as LiveChecks;
         const versionId = "1.0.0";
         const { pkg } = await served(folder, 0, {
            versionId,
            contract: CONTRACT,
            permits: {
               checks,
               version: { environmentId: "e", packageName: name, versionId },
               loadedAt: () => new Date(0),
               judgedBy: () => ({ contract: "captured", hostOwned: false }),
            },
         });
         return pkg;
      }

      const recorded = (
         pkg: Package,
         verdict: "bound" | "refused",
         handle = "a.parquet",
      ) => {
         const at = new Date();
         const verdicts = recordVerdicts(
            {
               generation: 1,
               handles: [
                  {
                     connectionName: "duckdb",
                     handle,
                     verdict,
                     reason: verdict === "bound" ? "healed" : verdict,
                     findings:
                        verdict === "bound"
                           ? undefined
                           : findingsOf(inputNamed(handle), ["a"], BROKEN).map(
                                (finding) =>
                                   finishFinding(
                                      finding,
                                      { environment: "env", package: "p" },
                                      at,
                                      "load",
                                   ),
                             ),
                  },
               ],
            } as Parameters<typeof recordVerdicts>[0],
            pkg.getInputContract(),
            at,
         );
         expect(pkg.applyRecordedVerdicts(verdicts, at)).toBe(true);
      };
      const ask = (pkg: Package, source: string) =>
         withModel(pkg, "base.malloy", async (model) => {
            const answer = await answerTo(
               model!,
               `run: ${source} -> { aggregate: n }`,
            );
            return (answer as { refused?: { name: string } }).refused?.name;
         });
      const buildOf = (pkg: Package, source: string) =>
         withModel(pkg, "base.malloy", async (model) => {
            const modelDef = model!.getModelDef()!;
            return await pkg.buildRefusal(
               source,
               modelDef.contents[source],
               modelDef,
            );
         });

      it("refuses what the host's record does, though the checks permit it, until one heals it", async () => {
         const pkg = await permitted("by-host", new Set());
         expect(await ask(pkg, "a")).toBeUndefined();
         recorded(pkg, "refused");
         for (const source of ["a", "joined"]) {
            expect(await ask(pkg, source)).toBe("SourceRefusedError");
            // A build is stopped by the checks alone.
            expect(await buildOf(pkg, source)).toBeUndefined();
         }
         expect(await ask(pkg, "b")).toBeUndefined();
         const inputs = () =>
            pkg.inputsAnswer().inputs!.map(({ verdict }) => verdict);
         expect(inputs()).toEqual(["refused", "bound"]);
         const degraded = pkg.degradedForStatus()!;
         expect(degraded.refusedInputs).toBe(1);
         expect(degraded.refused.map(({ source }) => source)).toEqual([
            "a",
            "joined",
            "a",
         ]);

         recorded(pkg, "bound");
         expect(await ask(pkg, "joined")).toBeUndefined();
         expect(pkg.degradedForStatus()).toBeUndefined();
         await pkg.releaseConnections();
      });

      it("says which sources a broken input refuses, and that none is left", async () => {
         const broken = new Set(["a.parquet"]);
         const pkg = await permitted("broken-input", broken);
         const codes = () => pkg.getInputFindings().map(({ code }) => code);
         const { refused, refusedInputs } = pkg.degradedForStatus()!;
         expect(refusedInputs).toBe(1);
         expect(refused.map(({ source }) => source)).toEqual([
            "a",
            "joined",
            "a",
         ]);
         expect(codes()).not.toContain("load-nothing-servable");
         broken.add("b.parquet");
         expect(pkg.degradedForStatus()!.refused).toHaveLength(4);
         expect(codes()).toContain("load-nothing-servable");
         expect(pkg.getInputFindings()).toEqual(pkg.getInputFindings());
         await pkg.releaseConnections();
      });
   });
});
