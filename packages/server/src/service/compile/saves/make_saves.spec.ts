// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   Malloy,
   Runtime,
   type Connection,
   type ModelDef,
   type SQLSourceDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { isDeepStrictEqual } from "util";
import {
   lacksItsData,
   malloyFilesOf,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import { withSteadyNames } from "../../../test_helpers/steady_names";
import { PackageLoadPool } from "../../package/load/package_load_pool";
import { compileURL } from "../../core/compile_root";
import { FileImports } from "../../model/file_imports";
import { mkSourceID } from "../../core/source_identity";
import { StoredTablesPlanner } from "../../materialization/plan/stored_tables";
import { modelReadsOf } from "../../inputs/model_reads";
import { compiledVersionKey } from "../../address/compiled_model_key";
import { VERSION_OUTPUT } from "../../address/compiler_output";
import { sha256Hex } from "../../address/digest";
import type { GivenInput, ReadInputs } from "./given_schemas";
import {
   makeSaves as answerOf,
   type MadeSave,
   type SavesAnswer,
   type SavesJob,
} from "./make_saves";
import type { MissingInput } from "./model_keys";
import { PackageFiles } from "./package_files";
import type { SavedFailure, SavedModel } from "./saved_model";
import { SaveStore } from "./save_store";
import { VersionFiles } from "./version_file";
import {
   makeWholeSaves,
   MOST_READS,
   savesAnswerOf,
   writeVersionFile,
} from "./whole_saves";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "make-saves-"));
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

const HELPER = path.join(
   import.meta.dir,
   "../../../test_helpers/make_saves_process.ts",
);

const on = { connection: "wh", dialect: "postgres" };
const fields = [
   { type: "number", name: "id", numberType: "integer" },
   { type: "string", name: "state" },
] as TableSourceDef["fields"];
const VIRTUAL = `##! experimental.virtual_source
type: rows is { id :: number }
source: v is wh.virtual('v')::rows
`;
const SQL = "SELECT 1 AS id, 'CA' AS state";
const INPUTS: GivenInput[] = [
   {
      ...on,
      kind: "table",
      name: "shop.orders",
      schema: {
         type: "table",
         name: "wh:shop.orders",
         tablePath: "shop.orders",
         ...on,
         fields,
      },
   },
   {
      ...on,
      kind: "sql",
      sql: SQL,
      schema: {
         type: "sql_select",
         name: "states",
         selectStr: SQL,
         ...on,
         fields,
      } as SQLSourceDef,
   },
];

/** A package of these files, in a folder of its own. */
function folderOf(files: Record<string, string>, name = "package"): string {
   const folder = path.join(fs.mkdtempSync(path.join(root, "p-")), name);
   for (const [file, text] of Object.entries(files)) {
      const at = path.join(folder, file);
      fs.mkdirSync(path.dirname(at), { recursive: true });
      fs.writeFileSync(at, text);
   }
   return folder;
}

function madeOf(answer: SavesAnswer): MadeSave[] {
   if ("made" in answer) return answer.made;
   throw new Error(`missing: ${JSON.stringify(answer.missing)}`);
}

const makeSaves = async (job: SavesJob) => madeOf(await answerOf(job));

const keysOf = (made: MadeSave[]) =>
   new Map(made.map(({ path, key }) => [path, key]));

let stores = 0;
const jobOf = (folder: string, changes: Partial<SavesJob> = {}): SavesJob => ({
   folder,
   directory: path.join(root, `saves-${stores++}`),
   paths: malloyFilesOf(folder),
   inputs: INPUTS,
   connections: [{ name: "wh" }],
   queriesLimited: false,
   ...changes,
});

async function saveOf(
   job: SavesJob,
   key: string | null | undefined,
): Promise<SavedModel & SavedFailure> {
   const read = await new SaveStore(job.directory).get(key!);
   if (!read.found) throw new Error(read.reason);
   return read.value as SavedModel & SavedFailure;
}

const FILES = {
   "base.malloy":
      "source: orders is wh.table('shop.orders') extend { measure: n is count() }",
   "mart.malloy":
      'import "base.malloy"\nsource: mart is orders extend { where: id > 1 }',
   "deep/top.malloy":
      'import "../mart.malloy"\nimport "../base.malloy"\nquery: q is mart -> { aggregate: n }',
};

type Found = Pick<GivenInput, "schema"> &
   ({ kind: "table"; name: string } | { kind: "sql"; sql: string });

/** `connection`, telling `found` of every schema it answers. */
function capturing(
   connection: DuckDBConnection,
   found: (input: Found) => void,
): Connection {
   return new Proxy(connection, {
      get(target, property) {
         if (property === "fetchSchemaForTables") {
            return async (asked: Record<string, string>, options: object) => {
               const answer = await target.fetchSchemaForTables(asked, options);
               for (const [key, name] of Object.entries(asked)) {
                  const schema = structuredClone(answer.schemas[key]) ?? null;
                  found({ kind: "table", name, schema });
               }
               return answer;
            };
         }
         if (property === "fetchSchemaForSQLStruct") {
            return async (
               asked: Parameters<Connection["fetchSchemaForSQLStruct"]>[0],
               options: object,
            ) => {
               const answer = await target.fetchSchemaForSQLStruct(
                  asked,
                  options,
               );
               const schema = structuredClone(answer.structDef) ?? null;
               found({ kind: "sql", sql: asked.selectStr, schema });
               return answer;
            };
         }
         const value = Reflect.get(target, property, target);
         return typeof value === "function" ? value.bind(target) : value;
      },
   }) as Connection;
}

describe("the saves of files whose inputs are not known yet", () => {
   const chain = (from: string) => `SELECT * FROM (${from}) AS x`;
   /** SQL over a query over SQL over a query over SQL. */
   const CHAIN = {
      ...FILES,
      "chain.malloy": `source: one is wh.sql("""${SQL}""")
source: two is wh.sql("""${chain("%{ one -> { select: * } }")}""")
source: three is wh.sql("""${chain("%{ two -> { select: * } }")}""")`,
   };
   /** The files `work` compiles, in order of their names. */
   const compiled = async (work: () => Promise<unknown>) => {
      const compiles = spyOn(Malloy, "compile");
      try {
         await work();
         return compiles.mock.calls
            .flatMap(
               ([{ url, parse }]) => parse?._translator.sourceURL ?? url ?? [],
            )
            .map((url) => path.basename(String(url)))
            .sort();
      } finally {
         compiles.mockRestore();
      }
   };
   /** Every SQL text of these files has the columns of the first. */
   const read = async (missing: MissingInput[]): Promise<ReadInputs> => {
      const found: ReadInputs = { inputs: [], connections: [] };
      for (const input of missing) {
         if (input.kind === "connection") {
            const name = input.connection;
            found.connections.push({ name, dialect: on.dialect });
         } else if (input.kind === "table") {
            const schema = INPUTS[0].schema as TableSourceDef;
            found.inputs.push({ ...input, schema });
         } else {
            const { sql } = input;
            const schema = INPUTS[1].schema as SQLSourceDef;
            found.inputs.push({
               ...input,
               schema: { ...schema, name: sql, selectStr: sql },
            });
         }
      }
      return found;
   };
   const unknown = { inputs: [] };

   it("compiles a file once when only its tables are missing", async () => {
      const job = jobOf(folderOf(FILES), unknown);
      const rounds: string[][] = [];
      const files = await compiled(() =>
         makeWholeSaves(job, (missing) => {
            rounds.push(missing.map(({ kind }) => kind));
            return read(missing);
         }),
      );
      expect(files).toEqual(["base.malloy", "mart.malloy", "top.malloy"]);
      expect(rounds).toEqual([["connection"], ["table"]]);
   });

   it("compiles only the file with SQL again, once for each step of a chain", async () => {
      const job = jobOf(folderOf(CHAIN), unknown);
      const asked: string[][] = [];
      let whole: Awaited<ReturnType<typeof makeWholeSaves>> | undefined;
      const parses = spyOn(Malloy, "parse");
      const files = await compiled(async () => {
         whole = await makeWholeSaves(job, (missing) => {
            asked.push(missing.map(({ kind }) => kind));
            return read(missing);
         });
      });
      expect(parses).toHaveBeenCalledTimes(4);
      parses.mockRestore();
      // The first text of the chain is written out, so the parse tells it.
      expect(asked).toEqual([
         ["connection"],
         ["table", "sql"],
         ["sql"],
         ["sql"],
      ]);
      expect(files).toEqual([
         "base.malloy",
         ...Array(3).fill("chain.malloy"),
         "mart.malloy",
         "top.malloy",
      ]);
      const { made, inputs, connections } = whole!;
      expect(made.every(({ state }) => state === "saved")).toBe(true);
      // The same as with the whole list at once.
      expect(await makeSaves({ ...job, inputs, connections })).toEqual(made);
      expect(await new SaveStore(job.directory).list()).toHaveProperty(
         "size",
         4,
      );
   });

   it("compiles a file once when its SQL is written out, beside a chain too", async () => {
      const states = `import "base.malloy"\nsource: states is wh.sql("${SQL}, 1 AS n")`;
      const files = { ...CHAIN, "a.malloy": states, "z.malloy": states };
      const job = jobOf(folderOf(files), unknown);
      expect(await compiled(() => makeWholeSaves(job, read))).toEqual([
         "a.malloy",
         "base.malloy",
         ...Array(3).fill("chain.malloy"),
         "mart.malloy",
         "top.malloy",
         "z.malloy",
      ]);
      // None is left under a key that the next text made old.
      expect((await new SaveStore(job.directory).list()).size).toBe(6);
   });

   it.each([
      `wh.sql("""${SQL}`,
      `wh.sql("${SQL}`,
      "wh.sql()",
      "wh.sql(1)",
      "wh.sql(",
      'wh.sql("""SELECT * FROM %{ one',
      'wh.sql("""SELECT * FROM %{ one }',
   ])("saves the others beside a file that does not parse: %s", async (sql) => {
      const files = { ...CHAIN, "broken.malloy": `source: a is ${sql}` };
      const { made } = await makeWholeSaves(
         jobOf(folderOf(files), unknown),
         read,
      );
      expect(
         made.flatMap(({ path, state }) => (state === "saved" ? [] : [path])),
      ).toEqual(["broken.malloy"]);
      expect(made.find(({ state }) => state === "failed")).toBeDefined();
   });

   it("refuses no file for a text that only a broken file writes out", async () => {
      const broken = `import "gone.malloy"\nsource: a is wh.sql("${SQL}, 2 AS n")`;
      const files = { ...FILES, "broken.malloy": broken };
      const asked: MissingInput[] = [];
      const { made } = await makeWholeSaves(
         jobOf(folderOf(files), unknown),
         async (missing) => {
            asked.push(...missing.filter(({ kind }) => kind === "sql"));
            const { inputs, connections } = await read(missing);
            return {
               connections,
               inputs: inputs.filter(({ kind }) => kind !== "sql"),
            };
         },
      );
      expect(asked).toHaveLength(1);
      expect(made.map(({ path, state }) => [path, state]).sort()).toEqual([
         ["base.malloy", "saved"],
         ["broken.malloy", "failed"],
         ["deep/top.malloy", "saved"],
         ["mart.malloy", "saved"],
      ]);
   });

   it("asks once for what a notebook's cells write out", async () => {
      const cell = (text: string) => `>>>malloy\n${text}\n`;
      const folder = folderOf({
         "book.malloynb":
            cell(
               `source: a is wh.sql("""SELECT 1 AS id,\r\n 'CA' AS state""")`,
            ) + cell(`source: b is wh.sql("${SQL}")\nrun: a -> { select: * }`),
      });
      const rounds: string[][] = [];
      const job = jobOf(folder, { ...unknown, paths: ["book.malloynb"] });
      const { made } = await makeWholeSaves(job, (missing) => {
         rounds.push(missing.map(({ kind }) => kind));
         return read(missing);
      });
      expect(made.map(({ state }) => state)).toEqual(["saved"]);
      expect(rounds).toEqual([["connection"], ["sql", "sql"]]);
   });

   it("saves no file that reads what could not be read, and saves the others", async () => {
      const job = jobOf(folderOf(CHAIN), unknown);
      const { made } = await makeWholeSaves(job, async (missing) => {
         const { inputs, connections } = await read(missing);
         return {
            connections,
            inputs: inputs.map((input) =>
               input.kind === "sql"
                  ? { ...input, schema: null, refused: "no such column" }
                  : input,
            ),
         };
      });
      expect(made.filter(({ state }) => state !== "saved")).toEqual([
         {
            path: "chain.malloy",
            key: expect.any(String),
            state: "refused",
            inputs: [{ ...on, kind: "sql", sql: SQL }],
         },
      ]);
      expect(await new SaveStore(job.directory).list()).toHaveProperty(
         "size",
         3,
      );
   });

   it("saves a virtual source, over the dialect of its connection alone", async () => {
      const folder = folderOf({
         "v.malloy": VIRTUAL,
         "over.malloy": `import "v.malloy"\nsource: w is v extend { measure: n is count() }\n`,
         "other.malloy": "##! experimental.givens\ngiven: x :: number is 1\n",
      });
      const as = (dialect: string) =>
         makeWholeSaves(jobOf(folder, unknown), async () => ({
            inputs: [],
            connections: [{ name: "wh", dialect }],
         }));
      const [one, two] = [await as("postgres"), await as("duckdb")];
      expect(one.made.map(({ state }) => state)).toEqual([
         "saved",
         "saved",
         "saved",
      ]);
      expect(one.dialects).toEqual([{ name: "wh", dialect: "postgres" }]);
      const [first, second] = [keysOf(one.made), keysOf(two.made)];
      for (const path of ["v.malloy", "over.malloy"]) {
         expect(first.get(path)).not.toBe(second.get(path)!);
      }
      expect(first.get("other.malloy")).toBe(second.get("other.malloy")!);
      const hashes = [];
      for (const saves of [one, two]) {
         const versions = new VersionFiles(
            path.join(root, `saves-${stores++}`),
         );
         const written = await writeVersionFile(versions, {
            ...saves,
            contentHash: "content",
         });
         hashes.push(written!.inputsHash);
      }
      expect(hashes[0]).not.toBe(hashes[1]!);
   });

   it("keeps the dialect in a virtual source's key where another file reads a table there", async () => {
      const folder = folderOf({
         "v.malloy": VIRTUAL,
         "table.malloy": "source: t is wh.table('shop.orders')\n",
      });
      const keyOf = async (dialect: string) => {
         const [table] = INPUTS;
         const job = jobOf(folder, {
            inputs: [
               { ...table, dialect, schema: { ...table!.schema, dialect } },
            ] as GivenInput[],
         });
         const made = await makeSaves(job);
         expect(made.map(({ state }) => state)).toEqual(["saved", "saved"]);
         return keysOf(made).get("v.malloy");
      };
      expect(await keyOf("postgres")).not.toBe((await keyOf("duckdb"))!);
   });

   describe("with its stored tables planned", () => {
      const storedTables = {
         materialization: null,
         versionScoped: false,
         extractReaderStored: [],
      };
      const planned = (files: Record<string, string>) =>
         makeWholeSaves(
            jobOf(folderOf(files), { ...unknown, storedTables }),
            read,
         );

      it("saves the models of a version whose tables cannot be planned, and says so", async () => {
         const finish = spyOn(StoredTablesPlanner.prototype, "finish");
         try {
            finish.mockRejectedValue(new Error("the planner is broken"));
            const saves = await planned({
               ...FILES,
               "never_live.malloy": `${VIRTUAL}
#(materialize) freshness.fallback=refuse
source: never_live is v -> { select: * }
`,
               "far.malloy": `import "never_live.malloy"
source: far is never_live -> { select: * }
source: unrelated is wh.table('shop.orders')
`,
            });
            expect(saves.made.map(({ state }) => state)).not.toContain(
               "unsaved",
            );
            expect(saves.storedTables?.facts).toEqual({
               failed: "the planner is broken",
               refusing: [
                  {
                     sourceID: expect.stringContaining("never_live"),
                     name: "never_live",
                  },
               ],
               sourceBases: {
                  [mkSourceID("far", compileURL("far.malloy").href)]: [
                     {
                        base: expect.stringContaining("never_live"),
                        by: "query",
                     },
                  ],
               },
            });
            // These may pass at another time, so the job fails with them.
            for (const error of [
               Object.assign(new Error("no space"), { code: "ENOSPC" }),
               new RangeError("out of stack"),
            ]) {
               finish.mockRejectedValue(error);
               // Not `rejects`, in which Bun can wait for ever after a spec with a worker.
               const ended = await planned(FILES).then(
                  () => "made",
                  (failed: Error) => failed.message,
               );
               expect(ended).toContain(error.message);
            }
         } finally {
            finish.mockRestore();
         }
      });

      it("plans none while a file has no save for a reason that may pass", async () => {
         const refusing = spyOn(SaveStore.prototype, "put").mockRejectedValue(
            Object.assign(new Error("does not read back"), {
               code: "ERR_STRING_TOO_LONG",
            }),
         );
         try {
            const { made, storedTables: got } = await planned(FILES);
            expect(made.map(({ state }) => state)).toContain("unsaved");
            expect(got?.facts).toBeUndefined();
            const job = jobOf(folderOf(FILES), unknown);
            const builds = await makeWholeSaves(
               { ...job, buildModels: true },
               read,
            ).then(
               () => "made",
               (failed: Error) => failed.message,
            );
            expect(builds).toContain("has no save: does not read back");
         } finally {
            refusing.mockRestore();
         }
      });

      it("leaves out the sources of a file with no model, and plans the others", async () => {
         const { storedTables: got } = await planned({
            ...FILES,
            "broken.malloy": "source: x is nothing_there\n",
         });
         const facts = got!.facts!;
         if ("failed" in facts) throw new Error(facts.failed);
         expect(JSON.stringify(facts.plan.plan!.omittedFiles)).toContain(
            "broken.malloy",
         );
      });
   });

   it("ends when nothing is answered, and when there is always more", async () => {
      const nothing = await makeWholeSaves(
         jobOf(folderOf(FILES), unknown),
         async () => ({ inputs: [], connections: [] }),
      );
      for (const outcome of nothing.made) {
         expect(outcome).toMatchObject({
            state: "refused",
            inputs: [{ kind: "connection", connection: "wh" }],
         });
      }

      let reads = 0;
      // SQL over a query over SQL, deeper than the rounds go.
      const deep = Array.from(
         { length: MOST_READS + 2 },
         (_, i) =>
            `source: s${i} is wh.sql("""${i ? chain(`%{ s${i - 1} -> { select: * } }`) : SQL}""")`,
      );
      const { made, inputs } = await makeWholeSaves(
         jobOf(folderOf({ "deep.malloy": deep.join("\n") }), unknown),
         (missing) => {
            reads++;
            return read(missing);
         },
      );
      expect(made).toMatchObject([{ state: "refused" }]);
      expect(reads).toBe(MOST_READS);
      expect(inputs.at(-1)).toHaveProperty(
         "refused",
         expect.stringContaining(`${MOST_READS} rounds`),
      );
   });
});

describe("the job that makes saves", () => {
   it("compiles each file once, then only what a change reaches", async () => {
      const job = jobOf(folderOf(FILES));
      const made = keysOf(await makeSaves(job));
      const saves = () =>
         fs
            .readdirSync(job.directory)
            .filter((name) =>
               fs.statSync(path.join(job.directory, name)).isFile(),
            )
            .map((name) => [
               name,
               fs.statSync(path.join(job.directory, name)).mtimeMs,
            ]);
      const first = saves();
      expect(first).toHaveLength(3);
      expect((await saveOf(job, made.get("deep/top.malloy"))).text).toBe(
         FILES["deep/top.malloy"],
      );

      expect(keysOf(await makeSaves(job))).toEqual(made);
      expect(saves()).toEqual(first);

      fs.appendFileSync(path.join(job.folder, "mart.malloy"), "\n// changed");
      const again = keysOf(await makeSaves(job));
      expect(again.get("base.malloy")).toBe(made.get("base.malloy")!);
      expect(again.get("mart.malloy")).not.toBe(made.get("mart.malloy")!);
      expect(again.get("deep/top.malloy")).not.toBe(
         made.get("deep/top.malloy")!,
      );
      expect(saves()).toHaveLength(5);
   });

   it("saves why a text fails, and the failure of a file that imports it", async () => {
      const job = jobOf(
         folderOf({
            "syntax.malloy": "source: is is",
            "over.malloy": 'import "syntax.malloy"\nsource: b is a',
            "missing.malloy": 'import "none.malloy"',
            "outside.malloy": 'import "../../../../../x.malloy"',
            "slash.malloy": 'import "a%2Fb.malloy"',
            "null.malloy": 'import "a%00.malloy"',
            "host.malloy": 'import "//host/x.malloy"',
            "escape.malloy": 'import "a%ZZ.malloy"',
            "cell.malloynb": ">>>malloy\nsource: is is\n",
            "styles.malloy":
               "--! styles bad.json\nsource: a is wh.table('shop.orders')",
            "bad.json": "{",
         }),
      );
      job.paths.push("cell.malloynb");
      const made = await makeSaves(job);
      expect(made).toHaveLength(10);
      for (const { path: file, key } of made) {
         const { failed } = await saveOf(job, key);
         expect([file, failed?.status]).toEqual([file, 424]);
      }
      expect(await makeSaves(job)).toEqual(made);
   });

   it("saves nothing of a file that names a connection which is not there, and says what the compiler does", async () => {
      const job = jobOf(
         folderOf({ "nowhere.malloy": "source: a is nowhere.table('t')" }),
      );
      const [made] = await makeSaves(job);
      expect(made).toMatchObject({
         state: "refused",
         unconfigured: {
            message: expect.stringContaining('No connection named "nowhere"'),
         },
      });
      expect((await new SaveStore(job.directory).get(made!.key!)).found).toBe(
         false,
      );
   });

   it("makes the same save in another process, but for the names Malloy draws", async () => {
      const folder = folderOf({
         ...FILES,
         "rich.malloy": `##! experimental { persistence access_modifiers givens }
given: STATE :: string
import "mart.malloy"
#(access_filter) state = $STATE
source: guarded is wh.sql("""${SQL}""") extend {
   primary_key: id
   #(index)
   dimension: place is state
   measure: n is count()
   # bar_chart
   view: by_place is { group_by: place; aggregate: n }
}
source: rolled is mart -> { group_by: state; aggregate: n } extend {
   join_one: guarded on state = guarded.state
}
# line_chart
query: q is rolled -> { group_by: state; aggregate: c is count() }`,
         "wrong.malloy": "source: a is missing",
      });
      const savesOf = async (env: Record<string, string>) => {
         const job = jobOf(folder);
         const run = Bun.spawnSync(
            [process.execPath, HELPER, JSON.stringify(job)],
            { cwd: root, env: { ...process.env, ...env } },
         );
         expect(run.stderr.toString()).toBe("");
         const { made } = JSON.parse(run.stdout.toString());
         expect(made).toHaveLength(5);
         const saves = await Promise.all(
            made.map(({ key }: MadeSave) => saveOf(job, key)),
         );
         expect(saves.flatMap(({ failed }) => failed?.message ?? [])).toEqual([
            expect.stringContaining("missing"),
         ]);
         return saves.map((save) => JSON.stringify(withSteadyNames(save)));
      };
      const first = await savesOf({ TZ: "UTC", LANG: "C" });
      expect(await savesOf({ TZ: "Asia/Tokyo", LANG: "de_DE" })).toEqual(first);
   });

   it("saves nothing of the folder the package is in", async () => {
      const files = {
         "missing.malloy": 'import "none.malloy"',
         "outside.malloy": 'import "../../../../../x.malloy"',
         "good.malloy": FILES["base.malloy"],
      };
      const jobs = [jobOf(folderOf(files)), jobOf(folderOf(files))];
      const bodies = await Promise.all(
         jobs.map(async (job) => {
            const saves = [];
            for (const { key } of await makeSaves(job)) {
               const save = await saveOf(job, key);
               expect(JSON.stringify(save)).not.toContain(path.basename(root));
               saves.push([key, withSteadyNames(save)]);
            }
            return saves;
         }),
      );
      expect(bodies[0]).toEqual(bodies[1]);
   });

   it("saves what a search field's own query reads under a connection's name, never its identity", async () => {
      const job = jobOf(
         folderOf({
            "a.malloy": `##! experimental.persistence
#(materialize)
source: stored is wh.sql("""${SQL}""")
source: a is stored extend {
   #(index)
   dimension: place is state
}`,
         }),
      );
      const [{ key }] = await makeSaves(job);
      const text = JSON.stringify((await saveOf(job, key)).entities);
      expect(text).toContain("sql_fingerprint");
      // The job is told a connection's name and dialect, and nothing else of it.
      expect(text).toContain("recorded_build_ids");
   });

   it("takes styles that no file can be for a file that is not there", async () => {
      const names = ["none", "a%2Fb", "//host/x", "a%ZZ"];
      const job = jobOf(
         folderOf(
            Object.fromEntries(
               names.map((name, i) => [
                  `${i}.malloy`,
                  `--! styles ${name}.json\n${FILES["base.malloy"]}`,
               ]),
            ),
         ),
      );
      const made = await makeSaves(job);
      expect(made).toHaveLength(4);
      for (const { key } of made) {
         const { styles } = await saveOf(job, key);
         expect(styles).toEqual({});
      }
   });

   it("makes no save of a file whose styles the disk did not give", async () => {
      const job = jobOf(
         folderOf({
            "a.malloy": `--! styles a.json\n${FILES["base.malloy"]}`,
            "a.json": "{}",
         }),
      );
      const readFile = fs.promises.readFile;
      const failing = spyOn(fs.promises, "readFile").mockImplementation(((
         ...[file, ...rest]: Parameters<typeof readFile>
      ) =>
         String(file).endsWith("a.json")
            ? Promise.reject(Object.assign(new Error("EIO"), { code: "EIO" }))
            : readFile(file, ...rest)) as typeof readFile);
      try {
         await expect(makeSaves(job)).rejects.toThrow("EIO");
         expect(failing).toHaveBeenCalled();
      } finally {
         failing.mockRestore();
      }
      expect(await new SaveStore(job.directory).list()).toHaveProperty(
         "size",
         0,
      );
      expect(await makeSaves(job)).toHaveLength(1);
   });

   it("saves a notebook with its cells, over the saves of its imports", async () => {
      const job = jobOf(
         folderOf({
            ...FILES,
            "book.malloynb": `>>>markdown
# Orders
>>>malloy
import "base.malloy"
>>>malloy
run: orders -> { aggregate: n }
>>>malloy
source: few is orders extend { where: id < 3 }
`,
            "prose.malloynb": ">>>markdown\nNothing else.\n",
         }),
      );
      job.paths = ["base.malloy", "book.malloynb", "prose.malloynb"];
      const made = keysOf(await makeSaves(job));
      const book = await saveOf(job, made.get("book.malloynb"));
      expect(
         book.cells?.map((cell) =>
            cell.type === "markdown"
               ? cell.text.trim()
               : [
                    cell.newSources.map(({ name }) => name),
                    cell.query !== undefined,
                    cell.queryInfo !== undefined,
                 ],
         ),
      ).toEqual([
         "# Orders",
         [["orders"], false, false],
         [[], true, true],
         [["few"], false, false],
      ]);
      expect(Object.keys(book.model.contents)).toEqual(["orders", "few"]);
      expect(book).not.toHaveProperty("entities");
      const prose = await saveOf(job, made.get("prose.malloynb"));
      expect(prose.cells).toHaveLength(1);
      expect(prose.model.contents).toEqual({});
   });

   it("saves what each tile of a report reads", async () => {
      const report = (
         layout: string,
      ) => `## artifact { layout=${layout} tiles=["orders -> of_state", "orders -> { aggregate: n }", "orders -> gone", "wh.table('shop.gone') -> { select: * }", "wh.sql('SELECT 1') -> { select: * }"] }
##! experimental.givens
given: STATE :: string
source: orders is wh.table('shop.orders') extend {
  measure: n is count()
  view: of_state is { where: state = $STATE; aggregate: n }
}`;
      const job = jobOf(
         folderOf({
            "grid.malloy": report("grid"),
            "linear.malloy": report("linear"),
            "plain.malloy": FILES["base.malloy"],
            // As in a loaded package, no report: the surface, a file that is
            // published as it is, and a grid without tiles.
            "index.malloy": report("grid"),
            "public/shown.malloy": report("grid"),
            "empty.malloy": `## artifact { layout=grid tiles=[] }`,
         }),
      );
      const made = keysOf(await makeSaves(job));
      const facts: Record<string, unknown> = {};
      for (const [file, key] of made) {
         const { report } = await saveOf(job, key);
         facts[file] = report && [
            report.layout,
            ...report.tiles.map(({ givens }) => givens && [...givens.reads]),
         ];
      }
      const read = [["STATE"], [], undefined, undefined, undefined];
      expect(facts).toEqual({
         "grid.malloy": ["grid", ...read],
         "linear.malloy": ["linear", ...read],
         "plain.malloy": undefined,
         "index.malloy": undefined,
         "public/shown.malloy": undefined,
         "empty.malloy": undefined,
      });
   });

   it("compiles a file from its parse, and keeps the compiler's warnings", async () => {
      const job = jobOf(
         folderOf({
            "a.malloy": `source: a is wh.table('shop.orders') extend {
  dimension: nothing is null
}`,
         }),
      );
      const compiles = spyOn(Malloy, "compile");
      try {
         const [{ key }] = await makeSaves(job);
         expect(compiles.mock.calls[0][0].parse).toBeDefined();
         const { problems } = await saveOf(job, key);
         expect(problems.map(({ severity }) => severity)).toEqual(["warn"]);
      } finally {
         compiles.mockRestore();
      }
   });

   it("says why one file has no save, and makes the others", async () => {
      const job = jobOf(folderOf(FILES));
      const refusing = spyOn(SaveStore.prototype, "put").mockRejectedValueOnce(
         Object.assign(new Error("does not read back"), {
            code: "ERR_STRING_TOO_LONG",
         }),
      );
      try {
         const made = await makeSaves(job);
         expect(
            made.flatMap((outcome) =>
               outcome.state === "unsaved" ? outcome.reason : [],
            ),
         ).toEqual(["does not read back"]);
         expect(refusing).toHaveBeenCalledTimes(3);
         refusing.mockRejectedValueOnce(
            Object.assign(new Error("full"), { code: "ENOSPC" }),
         );
         const other = { ...job, directory: `${job.directory}-other` };
         await expect(makeSaves(other)).rejects.toThrow("full");
      } finally {
         refusing.mockRestore();
      }
   });

   it("runs on the load worker, which reads no database for it", async () => {
      const job = jobOf(folderOf(FILES));
      const pool = new PackageLoadPool(1);
      try {
         const asked: string[] = [];
         const onWorker = (job: unknown, answer?: unknown) =>
            pool.makeSaves({
               packageName: "shop",
               packagePath: root,
               job,
               read: async (missing: MissingInput[]) => {
                  asked.push(...missing.map(({ kind }) => kind));
                  return answer ?? { inputs: INPUTS, connections: [] };
               },
            });
         const { made } = savesAnswerOf(await onWorker(job));
         expect(made).toEqual(await makeSaves(job));
         expect(asked).toEqual([]);
         expect(await new SaveStore(job.directory).list()).toHaveProperty(
            "size",
            3,
         );
         const lacking = {
            ...job,
            inputs: [],
            connections: [{ name: "wh", dialect: on.dialect }],
         };
         expect(savesAnswerOf(await onWorker(lacking))).toMatchObject({
            made,
            inputs: INPUTS,
         });
         expect(asked).toEqual(["table"]);
         // On Bun 1.4.4 `rejects` can wait for ever for a worker's answer.
         const refusalOf = (answer: Promise<unknown>) =>
            answer.then(() => "", String);
         expect(await refusalOf(onWorker(lacking, {}))).toContain(
            "read of a job's inputs gave no valid answer",
         );
         const failing = pool.makeSaves({
            packageName: "shop",
            packagePath: root,
            job: lacking,
            read: () => Promise.reject(new Error("the database is away")),
         });
         expect(await refusalOf(failing)).toContain("the database is away");
         const { paths: _, ...other } = job;
         expect(await refusalOf(onWorker(other))).toContain(
            "has no valid paths",
         );
         const rest = { inputs: [], connections: [] };
         for (const answer of [undefined, rest, { ...rest, made: [{}] }]) {
            expect(() => savesAnswerOf(answer)).toThrow("no valid answer");
         }
      } finally {
         await pool.shutdown();
      }
   });

   it("ends for files that import each other", async () => {
      const job = jobOf(
         folderOf({
            "a.malloy":
               "import \"b.malloy\"\nsource: a is wh.table('shop.orders')",
            "b.malloy":
               "import \"a.malloy\"\nsource: b is wh.table('shop.orders')",
         }),
      );
      expect((await makeSaves(job)).every(({ key }) => key)).toBe(true);
   });

   it("saves nothing when the inputs lack an SQL text", async () => {
      const folder = folderOf({
         "a.malloy": `source: a is wh.sql("""${SQL}""")`,
      });
      const job = jobOf(folder, { inputs: INPUTS.slice(0, 1) });
      expect(await answerOf(job)).toEqual({
         missing: [{ ...on, kind: "sql", sql: SQL }],
      });
      expect(await new SaveStore(job.directory).list()).toHaveProperty(
         "size",
         0,
      );
   });

   describe("a file that declares an extract its package's scan did not bind", () => {
      const EXTRACT = `#(extract) into="lake.x"
query: q is wh.table('shop.orders') -> { select: id }`;
      const REFUSED = "extract the package's load did not bind";
      // The scan reads no import in triple quotes, so it does not know of i.txt.
      const files = {
         "i.txt": EXTRACT,
         "m.malloy": 'import """i.txt"""\nsource: t is q',
      };

      it("is refused, and never compiled live", async () => {
         const job = jobOf(folderOf({ ...files, "own.malloy": EXTRACT }));
         fs.writeFileSync(
            path.join(job.folder, "cell.malloynb"),
            `>>>malloy\n${EXTRACT}\n`,
         );
         job.paths.unshift("cell.malloynb");
         for (const extracts of [
            undefined,
            { bound: [], rewrites: [], definitions: [], queries: [] },
         ]) {
            const made = await makeSaves({ ...job, extracts });
            expect(made).toMatchObject([
               { path: "cell.malloynb", state: "failed" },
               { path: "m.malloy", state: "failed" },
               { path: "own.malloy", state: "failed" },
            ]);
            for (const one of made) {
               expect(JSON.stringify(one)).toContain(REFUSED);
            }
         }
      });

      it("has another key where the scan bound the same text", async () => {
         const job = jobOf(folderOf(files));
         const [refused] = await makeSaves(job);
         const bound = [{ modelPath: "i.txt", sha256: sha256Hex(EXTRACT) }];
         const extracts = { bound, rewrites: [], definitions: [], queries: [] };
         const [saved] = await makeSaves({ ...job, extracts });
         expect(saved.state).toBe("saved");
         expect(saved.key).not.toBe(refused.key);
      });

      it("compiles a notebook that only writes about one", async () => {
         const job = jobOf(
            folderOf({ "prose.malloynb": `>>>markdown\n${EXTRACT}\n` }),
         );
         job.paths = ["prose.malloynb"];
         expect((await makeSaves(job))[0].state).toBe("saved");
      });

      it("keeps its own syntax error", async () => {
         const text = `${EXTRACT}\nsource: is is`;
         const job = jobOf(folderOf({ "own.malloy": text }));
         const [one] = await makeSaves(job);
         expect(one.state).toBe("failed");
         expect(JSON.stringify(one)).not.toContain(REFUSED);
      });

      it("ends the job when a text is written for a file that is not as it was scanned", async () => {
         const job = jobOf(folderOf(files));
         for (const modelPath of ["gone.malloy", "i.txt"]) {
            const bound = [{ modelPath, sha256: sha256Hex("another text") }];
            const extracts = {
               bound,
               rewrites: [{ modelPath, source: "" }],
               definitions: [],
               queries: [],
            };
            await expect(makeSaves({ ...job, extracts })).rejects.toThrow(
               `${modelPath} changed while the package was loaded. Load it again.`,
            );
         }
      });
   });

   it("compiles edited texts, and saves none of them", async () => {
      const job = jobOf(folderOf(FILES));
      const kept = keysOf(await makeSaves(job));
      const before = await new SaveStore(job.directory).list();
      const trial = [
         {
            path: "mart.malloy",
            text: "source: other is wh.table('shop.orders')",
         },
         {
            path: "new/x.malloy",
            text: 'import "../base.malloy"\nquery: x is orders -> { aggregate: n }',
         },
         { path: "wrong.malloy", text: "source: is is" },
      ];
      const paths = [...job.paths, "new/x.malloy", "wrong.malloy"];
      const answer = await makeSaves({ ...job, paths, trial });
      const made = new Map(answer.map((one) => [one.path, one]));
      expect(made.get("base.malloy")).toMatchObject({
         key: kept.get("base.malloy")!,
         state: "saved",
      });
      expect(made.get("base.malloy")).not.toHaveProperty("save");
      expect(made.get("mart.malloy")).toHaveProperty(
         "save.model.contents.other",
      );
      expect(made.get("new/x.malloy")).toHaveProperty("save.model.contents.x");
      // The second imports the edited file, which no longer has what it reads.
      for (const file of ["wrong.malloy", "deep/top.malloy"]) {
         expect(made.get(file)).toMatchObject({ state: "failed" });
         expect(made.get(file)).toHaveProperty("save.failed.problems.0");
      }
      expect(await new SaveStore(job.directory).list()).toEqual(before);
   });

   it("takes an edited text by any spelling of its path, and none outside the package", async () => {
      const job = jobOf(folderOf(FILES));
      const text = "source: other is wh.table('shop.orders')";
      const edited = (path: string) =>
         makeSaves({ ...job, trial: [{ path, text }] });
      const made = await edited("./deep/../base.malloy");
      expect(made.find(({ path }) => path === "base.malloy")).toHaveProperty(
         "save.model.contents.other",
      );
      await expect(edited("../base.malloy")).rejects.toThrow(
         "names no file of the package",
      );
   });

   it("checks the files as they are, and gives no version its unsaved models", async () => {
      const { storedTables: _, ...job } = jobOf(folderOf(FILES));
      const made = await makeSaves({ ...job, trial: [] });
      expect(made.map(({ state }) => state)).toEqual(made.map(() => "saved"));
      expect(await new SaveStore(job.directory).list()).toEqual(new Map());
      await expect(
         writeVersionFile(new VersionFiles(job.directory), {
            ...job,
            storedTables: undefined,
            contentHash: "content",
            made,
            dialects: [],
            rewritten: [],
         }),
      ).rejects.toThrow("not in the store");
   });

   it("follows an edited text's extract, and refuses one its scan did not bind", async () => {
      const job = jobOf(folderOf(FILES));
      const text = `#(extract) into="lake.x"
query: q is wh.table('shop.orders') -> { select: id }`;
      const source = "query: q is wh.table('shop.orders') -> { select: state }";
      job.paths = ["new.malloy"];
      const trial = [{ path: "new.malloy", text }];
      const bound = [{ modelPath: "new.malloy", sha256: sha256Hex(text) }];
      const extracts = {
         definitions: [],
         queries: [],
         bound,
         rewrites: [{ modelPath: "new.malloy", source }],
      };
      const [followed] = await makeSaves({ ...job, trial, extracts });
      expect(followed).toHaveProperty("save.model.contents.q");
      expect(JSON.stringify(followed)).toContain('"state"');
      const [refused] = await makeSaves({ ...job, trial });
      expect(refused.state).toBe("failed");
      expect(await new SaveStore(job.directory).list()).toEqual(new Map());
   });

   it("gives two versions one save, but not where a file names one's own folder", async () => {
      const files = {
         "shared/base.malloy": FILES["base.malloy"],
         "plain.malloy": 'import "shared/base.malloy"\nsource: a is orders',
         "own.malloy":
            'import "../1.0.0/shared/base.malloy"\nsource: a is orders',
      };
      const one = jobOf(folderOf(files, "1.0.0"));
      const two = { ...one, folder: folderOf(files, "2.0.0") };
      const first = keysOf(await makeSaves(one));
      const second = keysOf(await makeSaves(two));
      expect(second.get("plain.malloy")).toBe(first.get("plain.malloy")!);
      expect(second.get("own.malloy")).not.toBe(first.get("own.malloy")!);
      const reasonOf = async (job: SavesJob, key?: string | null) =>
         JSON.stringify((await saveOf(job, key)).failed);
      const own = await reasonOf(one, first.get("own.malloy"));
      expect(own).toContain("names the package's own folder");
      expect(own).not.toContain(root);
      expect(await reasonOf(two, second.get("own.malloy"))).toContain(
         "imports must stay inside the package",
      );
   });

   it("saves of every package what a compile of all its texts gives", async () => {
      const different: string[] = [];
      let compared = 0;
      for (const dir of REPOSITORY_PACKAGES) {
         if (lacksItsData(path.relative(REPOSITORY, dir))) continue;
         const connection = new DuckDBConnection("duckdb", ":memory:", dir);
         try {
            const files = new PackageFiles(dir);
            const whole = new Map<string, ModelDef>();
            const inputs = new Map<string, GivenInput>();
            const held = { connection: "duckdb", dialect: "duckdb" };
            const connections = {
               lookupConnection: async () =>
                  capturing(connection, (input) =>
                     inputs.set(
                        JSON.stringify([
                           input.kind,
                           "name" in input ? input.name : input.sql,
                        ]),
                        {
                           ...held,
                           ...input,
                        } as GivenInput,
                     ),
                  ),
            };
            for (const file of malloyFilesOf(dir)) {
               const { _modelDef } = await new Runtime({
                  urlReader: files.urlReader,
                  connections,
                  cacheManager: new FileImports({ connections }),
               })
                  .loadModel(compileURL(file))
                  .getModel();
               whole.set(file, _modelDef);
            }
            const job = jobOf(dir, {
               inputs: [...inputs.values()],
               connections: [{ name: "duckdb" }],
            });
            for (const outcome of await makeSaves(job)) {
               const { path: file, key } = outcome;
               const name = path.join(path.relative(REPOSITORY, dir), file);
               const save =
                  outcome.state === "saved"
                     ? await saveOf(job, key)
                     : undefined;
               const same =
                  JSON.stringify(withSteadyNames(save?.model)) ===
                  JSON.stringify(withSteadyNames(whole.get(file)));
               if (!same) {
                  different.push(
                     `${name}: ${save ? "another model" : JSON.stringify(outcome)}`,
                  );
               }
               // Worked out over the model in hand, it is that of the save read back.
               const reads =
                  save &&
                  (await modelReadsOf(file, [
                     save.model,
                     ...(save.cells ?? []).flatMap((cell) =>
                        cell.type === "code" ? [cell.model] : [],
                     ),
                  ]));
               if (!isDeepStrictEqual(outcome.reads, reads)) {
                  different.push(`${name}: other reads`);
               }
               compared++;
            }
         } finally {
            await connection.close();
         }
      }
      expect(different).toEqual([]);
      expect(compared).toBeGreaterThan(150);
   }, 300_000);
});

describe("the version's file, once its saves are made", () => {
   const lake = { connection: "lake", dialect: "duckdb" };
   /** The schemas of the other tests, on a DuckDB connection. */
   const onLake = INPUTS.map(
      (input) =>
         ({
            ...input,
            ...lake,
            schema: { ...input.schema, ...lake },
         }) as GivenInput,
   );
   const lakeJob = (files: Record<string, string>) => {
      const folder = folderOf(files);
      return jobOf(folder, {
         inputs: onLake,
         connections: [{ name: "lake" }],
         paths: Object.keys(files),
      });
   };
   const write = async (
      { directory, inputs, connections }: SavesJob,
      made: MadeSave[],
   ) => {
      const versions = new VersionFiles(directory);
      const written = await writeVersionFile(versions, {
         inputs,
         connections,
         contentHash: "content",
         made,
         rewritten: [],
         dialects: [],
      });
      if (written === undefined) return undefined;
      const { key, inputsHash } = written;
      expect(key).toBe(
         compiledVersionKey({
            contentHash: "content",
            inputsHash,
            compilerOutput: VERSION_OUTPUT,
         }),
      );
      const read = await versions.get(key);
      if (!read.found) throw new Error(read.reason);
      return { key, ...read };
   };

   it("says what each file exports, and which definitions hold each SQL text", async () => {
      const table = { catalog: "", schema: "shop", table: "orders" };
      const job = lakeJob({
         "orders.malloy": `##! experimental { sql_functions givens }
given: MOST :: number is sql_number("40 + 2")
source: orders is lake.table('shop.orders') extend { measure: n is count() }
source: raw is lake.sql("""${SQL}""")
source: joined is raw extend { join_one: orders on id = orders.id }
query: first_orders is orders -> { select: * }`,
         "top.malloy":
            'import { joined } from "orders.malloy"\nexport { joined }',
         "report.malloy": `## artifact { layout=linear tiles=["orders -> { aggregate: n }"] }
import "orders.malloy"`,
         "wrong.malloy": "source: a is missing",
         "wrong_report.malloy": `## artifact { layout=grid tiles=["a -> v"] }
source: a is missing`,
      });
      const { version, gone } = (await write(job, await makeSaves(job)))!;
      expect(gone).toEqual([]);
      const [orders, report, top, wrong, wrongReport] = version.files;
      const at = (name: string, line: number, character: number) => ({
         name,
         declaredAt: { path: "orders.malloy", line, character },
      });
      expect(orders).toMatchObject({
         state: "saved",
         exports: {
            sources: [at("orders", 2, 8), at("raw", 3, 8), at("joined", 4, 8)],
            queries: [at("first_orders", 5, 7)],
         },
      });
      const texts = orders.state === "saved" ? orders.authorSql : [];
      expect(
         Object.fromEntries(
            texts.map(({ sql, definitions, reads }) => [
               sql,
               [definitions, reads],
            ]),
         ),
      ).toEqual({
         "SELECT * FROM shop.orders": [
            ["first_orders", "joined", "orders"],
            [table],
         ],
         [SQL]: [["joined", "raw"], []],
         "SELECT 40 + 2": [[], []],
      });
      expect(texts).toHaveLength(3);
      expect(top).toMatchObject({
         exports: { sources: [at("joined", 4, 8)], queries: [] },
      });
      expect(report).toMatchObject({ report: { layout: "linear" } });
      expect(wrong).toMatchObject({
         state: "failed",
         failed: { status: 424 },
      });
      expect(wrong.report).toBeUndefined();
      expect(wrongReport).toMatchObject({
         state: "failed",
         report: { layout: "grid" },
      });
   });

   it("tells of a text that is outside every definition too as of the whole file", async () => {
      const source = `source: raw is lake.sql("""${SQL}""")`;
      const read = `lake.sql("""${SQL}""") -> { select: * }`;
      const job = lakeJob({
         "import.malloy": `import "raw.malloy"\nrun: ${read}`,
         "raw.malloy": source,
         "reads.malloy": `${source}\nrun: raw -> { select: * }`,
         "refines.malloy": `${source}\nrun: raw extend { dimension: i is id } -> { select: i }`,
         "run.malloy": `${source}\nrun: ${read}`,
         "cell.malloynb": `>>>malloy\n${source}\n>>>malloy\nrun: ${read}\n>>>malloy\nrun: raw -> { select: * }\n`,
      });
      const made = await makeSaves(job);
      expect(
         Object.fromEntries(
            made.map((one) => [
               one.path,
               one.state === "saved" &&
                  one.authorSql.map((text) => text.definitions),
            ]),
         ),
      ).toEqual({
         "import.malloy": [[]],
         "raw.malloy": [["raw"]],
         "reads.malloy": [["raw"]],
         "refines.malloy": [[]],
         "run.malloy": [[]],
         "cell.malloynb": [[]],
      });
   });

   it("has another key when an input changes, and names the inputs a file was refused for", async () => {
      const job = lakeJob({
         "a.malloy": "source: a is lake.table('shop.orders')",
      });
      const refused = {
         ...job,
         inputs: [
            { ...lake, kind: "table", name: "shop.orders", schema: null },
         ] as GivenInput[],
      };
      const one = await write(job, await makeSaves(job));
      const two = await write(refused, await makeSaves(refused));
      expect(two?.key).not.toBe(one!.key);
      expect(two?.version.files).toMatchObject([
         { state: "refused", inputs: [{ name: "shop.orders" }] },
      ]);
      expect(two!.version.files[0]).not.toHaveProperty("unreadTables");
   });

   it("is not written while a file has no save for a reason that may pass", async () => {
      const job = lakeJob({
         "a.malloy": "source: a is lake.table('shop.orders')",
      });
      const [{ path: file, key }] = await makeSaves(job);
      const made: MadeSave[] = [
         { path: file, key, state: "unsaved", reason: "no memory" },
      ];
      expect(await write(job, made)).toBeUndefined();
      expect(fs.existsSync(path.join(job.directory, "versions"))).toBe(false);
   });

   it("is written after a crash from the saves that were made, and those made again", async () => {
      const files = Object.fromEntries(
         Array.from({ length: 60 }, (_, i) => [
            `${i}.malloy`,
            `source: s${i} is lake.table('shop.orders')`,
         ]),
      );
      const job = lakeJob(files);
      const saves = () =>
         fs.existsSync(job.directory)
            ? fs
                 .readdirSync(job.directory)
                 .filter((name) => /^[0-9a-f]{64}$/.test(name))
            : [];
      const run = Bun.spawn([process.execPath, HELPER, JSON.stringify(job)], {
         cwd: root,
         stdout: "ignore",
         stderr: "ignore",
      });
      while (saves().length === 0 && run.exitCode === null) await Bun.sleep(1);
      run.kill("SIGKILL");
      await run.exited;
      const before = saves();
      expect(before.length).toBeGreaterThan(0);
      expect(before.length).toBeLessThan(60);
      const loads = spyOn(Malloy, "compile");
      try {
         const { version, gone } = (await write(job, await makeSaves(job)))!;
         expect(loads).toHaveBeenCalledTimes(60 - before.length);
         expect(version.files).toHaveLength(60);
         expect(gone).toEqual([]);
      } finally {
         loads.mockRestore();
      }
   });
});
