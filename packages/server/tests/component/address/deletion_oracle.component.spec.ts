// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deletion oracle (docs/addressing-design.md §3). It assumes nothing
 * about the walk or the compiled form; it only reads what changes.
 *
 * - Per file, over every source of every hammer corpus model that
 *   materializes: blank in turn each file its compile read. A file whose
 *   removal changes the source's compiled definition, or fails the compile,
 *   must be one the text walk hashed: the source's own file or an
 *   ancestor's.
 * - Per definition, over the same sources: blank in turn each definition
 *   of each file the walk hashed. One whose removal changes what the source
 *   computes (its compiled definition without its notes and positions), or
 *   breaks the source's own declaration, must change the text the walk
 *   reads for it.
 * - Per annotation key, over the seed packages below, as their build plans
 *   address them: drop in turn each key of each stored table's annotation.
 *   A key whose removal changes what the table is built from or what it
 *   stores, or that its class names content, must move the text address.
 * - Per package file, over the seed packages, as published versions: a
 *   file whose blanking changes a source's definition or fails its compile
 *   is read by it, so a version that changes that file must move the
 *   source's text address, however it is read (`.table()`, `.sql()`, a
 *   `%{}` embed, an ancestor's read).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type Connection,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { MATERIALIZE_KEY_CLASSES } from "../../../src/service/address/annotation_key_classes";
import { storedTextKey } from "../../../src/service/address/stored_address";
import { storedDeclarationTexts } from "../../../src/service/extracts/extract_scan";
import { modelDefOf } from "../../../src/service/governance/ir/compiled_model";
import { compilePackageBuildPlan } from "../../../src/service/materialization/plan/build_plan_compile";
import {
   closeCorpus,
   HAMMER_URL,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../src/test_helpers/persist_corpus";
import { textAddressPackages } from "../../../src/test_helpers/text_address_packages";

/** Each violation: an input whose removal changed a source the walk did not hash it for. */
const violations: string[] = [];
let checked = 0;
let definitionsBlanked = 0;
let root: string;

/** A compile of `files` at `entry`: each source's definition, or the failure. */
async function definitions(
   files: ReadonlyMap<string, string>,
   entry: string,
   connections: FixedConnectionMap,
   read?: Set<string>,
): Promise<Record<string, unknown> | { failed: unknown }> {
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) => {
            read?.add(url.href);
            const text = files.get(url.href);
            if (text === undefined) throw new Error(`not found: ${url.href}`);
            return text;
         },
      },
      connections,
   });
   try {
      const def = modelDefOf(
         await runtime.loadModel(new URL(entry)).getModel(),
      );
      return (def as { contents: Record<string, unknown> }).contents;
   } catch (failed) {
      return { failed };
   }
}

const isFailure = (
   value: Record<string, unknown> | { failed: unknown },
): value is { failed: unknown } =>
   Object.keys(value).length === 1 && "failed" in value;

const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g;

/**
 * What a definition computes: its compiled form without its notes, its
 * source positions and the ids each compile mints afresh, none of which
 * defines content.
 */
function computed(definition: unknown): string {
   return JSON.stringify(definition, (key, value) =>
      key === "annotation" ||
      key === "modelAnnotation" ||
      key === "location" ||
      key === "at"
         ? undefined
         : typeof value === "string"
           ? value.replace(UUID, "<id>")
           : value,
   );
}

/** A top-level definition of a file: its first and last line, its notes included. */
interface Definition {
   from: number;
   to: number;
}

const STATEMENT = /^(source|query|run|given)\s*:|^import\b/;

/**
 * Each top-level definition of `text`, by its lines: a statement and the
 * `#` notes above it. A model-level `##` line is none: the per-file pass
 * covers it.
 */
function definitionsOf(text: string): Definition[] {
   const lines = text.split("\n");
   const starts: number[] = [];
   for (const [i, line] of lines.entries()) {
      if (!STATEMENT.test(line)) continue;
      let from = i;
      while (from > 0 && /^#(?!#)/.test(lines[from - 1])) from--;
      starts.push(from);
   }
   return starts.map((from, i) => {
      let to = (starts[i + 1] ?? lines.length) - 1;
      while (to > from && /^\s*$|^##/.test(lines[to])) to--;
      return { from, to };
   });
}

/** `text` with the lines of `blanked` emptied, every other line where it was. */
function blank(text: string, blanked: readonly Definition[]): string {
   const lines = text.split("\n");
   for (const { from, to } of blanked) {
      for (let i = from; i <= to; i++) lines[i] = "";
   }
   return lines.join("\n");
}

/** The 0-based line of a compile failure's first problem in `url`, if any. */
function problemLines(failed: unknown): { url: string; line: number }[] {
   const problems = (failed as { problems?: unknown[] }).problems ?? [];
   return problems.flatMap((p) => {
      const at = (
         p as {
            severity?: string;
            at?: { url?: string; range?: { start?: { line?: number } } };
         }
      ).at;
      if ((p as { severity?: string }).severity === "warn") return [];
      return typeof at?.url === "string" &&
         typeof at.range?.start?.line === "number"
         ? [{ url: at.url, line: at.range.start.line }]
         : [];
   });
}

/**
 * Whether blanking `removed` changes what source `name` computes. A compile
 * that fails elsewhere is followed: each definition a problem lands in is
 * blanked too, until the compile passes or a problem lands in the
 * source's own declaration. Undefined when the failure cannot be placed.
 */
async function changesSource(
   files: ReadonlyMap<string, string>,
   entry: string,
   connections: FixedConnectionMap,
   removed: { url: string; definition: Definition },
   own: Definition,
   name: string,
   before: string,
): Promise<boolean | undefined> {
   const blanked = new Map<string, Definition[]>([
      [removed.url, [removed.definition]],
   ]);
   for (let round = 0; round < 50; round++) {
      const current = new Map(files);
      for (const [url, list] of blanked) {
         current.set(url, blank(files.get(url) as string, list));
      }
      const after = await definitions(current, entry, connections);
      if (!isFailure(after)) {
         return after[name] === undefined || computed(after[name]) !== before;
      }
      const lines = problemLines(after.failed);
      if (lines.length === 0) return undefined;
      let grew = false;
      for (const { url, line } of lines) {
         if (url === entry && line >= own.from && line <= own.to) return true;
         const text = files.get(url);
         if (text === undefined) return undefined;
         const hit = definitionsOf(text).find(
            (d) => line >= d.from && line <= d.to,
         );
         if (!hit) return undefined;
         const list = blanked.get(url) ?? [];
         if (list.some((d) => d.from === hit.from)) continue;
         list.push(hit);
         blanked.set(url, list);
         grew = true;
      }
      if (!grew) return undefined;
   }
   return undefined;
}

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "deletion-oracle-"));
   const { models } = await hammerModels(materializes);
   for await (const model of releasingEach(models)) {
      const relative = model.entry.slice(HAMMER_URL.length);
      const pkg = relative.split("/")[0];
      const pkgRoot = path.join(
         root,
         model.label.replace(/[^\w.-]/g, "_"),
         pkg,
      );
      const fileOf = (url: string) => {
         const rel = url.slice(HAMMER_URL.length);
         return rel.startsWith(`${pkg}/`) ? rel.slice(pkg.length + 1) : null;
      };
      for (const [url, text] of model.files) {
         const file = fileOf(url);
         if (file === null) continue;
         const at = path.join(pkgRoot, file);
         fs.mkdirSync(path.dirname(at), { recursive: true });
         fs.writeFileSync(at, text);
      }
      const texts = await storedDeclarationTexts({ packagePath: pkgRoot });
      const connections = new FixedConnectionMap(
         new Map([...model.connections]),
         [...model.connections.keys()][0],
      );
      const read = new Set<string>();
      const before = await definitions(
         model.files,
         model.entry,
         connections,
         read,
      );
      if (isFailure(before)) continue;
      const modelPath = relative.slice(pkg.length + 1);
      const entryText = model.files.get(model.entry) as string;
      for (const name of Object.keys(before)) {
         const text = texts.get(storedTextKey(modelPath, name));
         // Only the entry file's own definitions: an imported one is checked
         // where its own file is the entry.
         if (!text) continue;
         checked++;
         const hashed = new Set([
            modelPath,
            ...text.ancestors.map((a) => a.modelPath),
         ]);
         // Per file.
         for (const url of read) {
            const file = fileOf(url);
            if (file === null || hashed.has(file)) continue;
            const blanked = new Map(model.files);
            blanked.set(url, "");
            const after = await definitions(blanked, model.entry, connections);
            if (
               isFailure(after) ||
               JSON.stringify(after[name]) !== JSON.stringify(before[name])
            ) {
               violations.push(
                  `${model.label} ${name}: ${file} ${isFailure(after) ? "fails the compile" : "changes the definition"} but is not hashed`,
               );
            }
         }
         // Per definition, in each file the walk hashed.
         const own = definitionsOf(entryText).find((d) =>
            new RegExp(`^(source|query)\\s*:\\s*${name}\\b`, "m").test(
               entryText
                  .split("\n")
                  .slice(d.from, d.to + 1)
                  .join("\n"),
            ),
         );
         if (!own) continue;
         const was = computed(before[name]);
         const textWas = JSON.stringify(text);
         for (const url of read) {
            const file = fileOf(url);
            if (file === null || !hashed.has(file)) continue;
            const fileText = model.files.get(url) as string;
            for (const definition of definitionsOf(fileText)) {
               if (url === model.entry && definition.from === own.from) {
                  continue;
               }
               definitionsBlanked++;
               const changed = await changesSource(
                  model.files,
                  model.entry,
                  connections,
                  { url, definition },
                  own,
                  name,
                  was,
               );
               if (!changed) continue;
               const textsAfter = await storedDeclarationTexts({
                  packagePath: pkgRoot,
                  overlay: new Map([[file, blank(fileText, [definition])]]),
               });
               const after = textsAfter.get(storedTextKey(modelPath, name));
               if (after !== undefined && JSON.stringify(after) === textWas) {
                  violations.push(
                     `${model.label} ${name}: ${file} lines ${definition.from + 1}-${definition.to + 1} change what it computes but not its text`,
                  );
               }
            }
         }
      }
   }
}, 600000);

afterAll(async () => {
   await closeCorpus();
   fs.rmSync(root, { recursive: true, force: true });
});

describe("the deletion oracle over the hammer corpus", () => {
   it("finds every file and definition a source depends on in what its walk hashed", () => {
      // The corpus must be real: a loader regression that found nothing
      // would pass vacuously.
      expect(checked).toBeGreaterThan(100);
      expect(definitionsBlanked).toBeGreaterThan(checked);
      expect(violations).toEqual([]);
   });
});

// ---------------------------------------------------------------------------
// The seed packages, addressed by their build plans.
// ---------------------------------------------------------------------------

const ROWS = `duckdb.sql("SELECT 1 AS id, 10 AS amount, 'A' AS category, TIMESTAMP '2024-01-01' AS at")`;
const JOINED = `
source: dim is duckdb.sql("SELECT 'A' AS category, 5 AS more") extend { primary_key: category }
source: items is duckdb.sql("SELECT 1 AS order_id, 'x' AS sku UNION ALL SELECT 1, 'y'") extend { primary_key: sku }
source: tags is duckdb.sql("SELECT 1 AS order_id, 't' AS tag") extend { primary_key: tag }
`;
const JOINS = `primary_key: id
  join_one: dim on category = dim.category
  join_many: items on id = items.order_id
  join_many: tags on id = tags.order_id`;

/** A seed: a model whose one stored table's annotation is `keys`, written by `model`. */
interface AnnotationSeed {
   keys: string[];
   model: (keys: readonly string[]) => string;
}

const materialize = (body: string) => (keys: readonly string[]) =>
   `${JOINED}\n#(materialize) ${keys.join(" ")}\nsource: stored is ${ROWS} extend {\n  ${JOINS}\n${body}}`;

const ANNOTATION_SEEDS: Record<string, AnnotationSeed> = {
   "an inlined join_one": {
      keys: ['inline=["dim"]', 'name="seed_one"', 'freshness.window="1h"'],
      model: materialize(""),
   },
   "a pair table": {
      keys: ['inline=["items"]', 'freshness.window="1h"'],
      model: materialize(""),
   },
   "a pair table of two paths and a join_one": {
      keys: ['inline=["tags", "items", "dim"]', 'name="seed_pair"'],
      model: materialize(""),
   },
   "an incremental source": {
      keys: ['refresh="incremental"', 'watermark="at"', 'lookback="2d"'],
      model: (keys) =>
         `#(materialize) ${keys.join(" ")}\nsource: stored is ${ROWS} extend { primary_key: id }`,
   },
   "a named query": {
      keys: ['name="seed_query"', 'freshness.window="1h"'],
      model: (keys) =>
         `source: base is ${ROWS}\n#(materialize) ${keys.join(" ")}\nquery: stored is base -> { group_by: category }`,
   },
};

/** What a planned table is built from and stores: its build's SQL and its stored layout. */
function writes(table: {
   target?: { sql?: string; buildSQL?: string };
   materialize?: Record<string, unknown>;
   rollup?: Record<string, unknown>;
}): string {
   const m = table.materialize ?? {};
   return JSON.stringify([
      table.target?.buildSQL ?? table.target?.sql,
      m.columns,
      m.storedColumns,
      m.pair,
      m.pairBlocks,
      table.rollup?.grainDimensions,
   ]);
}

const seeds = textAddressPackages();

afterAll(async () => {
   await seeds.cleanup();
});

/**
 * `text` with the directory `dir` (and its real path) replaced by `as`: as
 * spelled, as JSON escapes it, and with forward slashes, the way a Windows
 * path's file URL spells it.
 */
function maskDir(text: string, dir: string, as: string): string {
   return [fs.realpathSync(dir), dir]
      .flatMap((at) => [
         JSON.stringify(at).slice(1, -1),
         at,
         at.replaceAll("\\", "/"),
      ])
      .reduce((masked, at) => masked.split(at).join(as), text);
}

/** Each planned table's text address and what it writes, by its source's name. */
async function planned(
   files: Record<string, string>,
   versionId?: string,
): Promise<Record<string, { text: unknown; writes: string }>> {
   const pkg = await seeds.create(
      files,
      versionId,
      versionId ? true : undefined,
   );
   const compiled = await compilePackageBuildPlan(pkg);
   // Each package is a fresh directory, which its source ids name.
   const dir = pkg.getPackagePath();
   const out: Record<string, { text: unknown; writes: string }> = {};
   for (const [id, table] of Object.entries(compiled.tables)) {
      out[table.source.name] = {
         text: compiled.textAddresses?.[id],
         writes: maskDir(
            writes(table as Parameters<typeof writes>[0]),
            dir,
            "<pkg>",
         ),
      };
   }
   return out;
}

const keyOf = (written: string) => /^[\w]+/.exec(written)?.[0] ?? written;

describe("the deletion oracle over each annotation key", () => {
   it("moves the text address for each key whose removal changes what a table writes", async () => {
      const found: string[] = [];
      let dropped = 0;
      for (const [label, seed] of Object.entries(ANNOTATION_SEEDS)) {
         const all = await planned({ "m.malloy": seed.model(seed.keys) });
         const [table, ...others] = Object.keys(all);
         expect({ label, others }).toEqual({ label, others: [] });
         for (const key of seed.keys) {
            dropped++;
            const without = await planned({
               "m.malloy": seed.model(seed.keys.filter((k) => k !== key)),
            });
            const before = all[table];
            const after = without[table];
            const content =
               MATERIALIZE_KEY_CLASSES[keyOf(key)] === "content" ||
               after === undefined ||
               after.writes !== before.writes;
            if (content && after?.text === before.text) {
               found.push(
                  `${label}: dropping ${key} changes what it writes but not its text address`,
               );
            }
         }
      }
      expect(dropped).toBeGreaterThan(5);
      expect(found).toEqual([]);
   });
});

describe("the deletion oracle over each package file a source reads", () => {
   const SEEDS: Record<string, string> = {
      ".table()": `#(materialize)\nsource: stored is duckdb.table('data/o.csv') -> { group_by: id }`,
      ".sql()": `#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM 'data/o.csv'""") -> { group_by: id }`,
      "read_csv() in .sql()": `#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM read_csv('data/o.csv')""") -> { group_by: id }`,
      "an ancestor's .sql()": `source: o is duckdb.sql("""SELECT * FROM 'data/o.csv'""")\n#(materialize)\nsource: stored is o -> { group_by: id }`,
      "a %{} embed": `source: o is duckdb.table('data/o.csv')\n#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM %{ o -> { group_by: id } }""")`,
   };
   const DATA = { "data/o.csv": "id\n1\n", "data/p.csv": "id\n3\n" };

   /** Whether blanking data file `file` changes `model`'s stored source or fails its compile. */
   async function reads(model: string, file: string): Promise<boolean> {
      // Each compile on a fresh directory and connection: a connection keeps
      // the schemas it has read.
      const compile = async (data: Record<string, string>) => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "oracle-files-"));
         const connection = new DuckDBConnection("duckdb", ":memory:", dir);
         try {
            for (const [rel, text] of Object.entries(data)) {
               fs.mkdirSync(path.dirname(path.join(dir, rel)), {
                  recursive: true,
               });
               fs.writeFileSync(path.join(dir, rel), text);
            }
            const url = pathToFileURL(path.join(dir, "m.malloy")).href;
            const contents = await definitions(
               new Map([[url, model]]),
               url,
               new FixedConnectionMap(
                  new Map([["duckdb", connection as unknown as Connection]]),
                  "duckdb",
               ),
            );
            return isFailure(contents)
               ? "failed"
               : maskDir(computed(contents.stored), dir, "<dir>");
         } finally {
            await connection.close();
            fs.rmSync(dir, { recursive: true, force: true });
         }
      };
      const before = await compile(DATA);
      expect({ model, before }).not.toEqual({ model, before: "failed" });
      return (await compile({ ...DATA, [file]: "" })) !== before;
   }

   it("moves a published version's text address with each file a source's blanking shows it reads", async () => {
      const found: string[] = [];
      let read = 0;
      for (const [label, model] of Object.entries(SEEDS)) {
         for (const file of Object.keys(DATA)) {
            if (!(await reads(model, file))) continue;
            read++;
            const one = await planned({ "m.malloy": model, ...DATA }, "1.0.0");
            const two = await planned(
               { "m.malloy": model, ...DATA, [file]: "id\n7\n" },
               "2.0.0",
            );
            if (two.stored?.text === one.stored?.text) {
               found.push(
                  `${label}: a changed ${file} does not move its text address`,
               );
            }
         }
      }
      // Each seed reads data/o.csv, and none data/p.csv.
      expect(read).toBe(Object.keys(SEEDS).length);
      expect(found).toEqual([]);
   });
});
