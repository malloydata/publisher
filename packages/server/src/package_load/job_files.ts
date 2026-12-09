// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one package load shares across the `.malloy` models it compiles,
 * so a file that another imports is translated once: without it a root
 * `index.malloy` that imports every model translates the whole package a
 * second time, all on the load worker's one thread.
 *
 * Here one store of translations serves every model's imports (see
 * ModelCacheView), so each file is translated once per load, and each model
 * starts once the package files it imports have compiled, so their
 * translations are stored before it asks for them.
 */
import {
   CacheManager,
   InMemoryModelCache,
   type CachedModel,
   type URLReader,
} from "@malloydata/malloy";
import type { DataStyles } from "@malloydata/render";
import { createHash } from "crypto";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { MODEL_FILE_SUFFIX } from "../constants";
import { dataStylesForFile } from "../data_styles";

type TextReader = {
   readURL: (url: URL) => Promise<string>;
   /** The text a url was read as before a rewrite: what the load records. */
   original?: (url: URL) => string | undefined;
};

/**
 * A model whose imports come from the cache never reads them, so what a
 * model needs from the files it imports is kept here rather than per model:
 * the text of every file read (a load's files cannot change during it, and
 * the entity plan slices imported definitions out of them), and each file's
 * own data styles.
 */
export interface JobFiles {
   /** Reads each URL once, however many models ask for it at once. */
   reader: TextReader;
   /** Every text read in the load, by URL: each file's own text. */
   texts: Map<string, string>;
   /**
    * The text the compiler was handed for a file the load re-rooted (an
    * extract's readers), by URL; the IR's locations index it, not the
    * file's own text. Absent for a file read as it is.
    */
   compiledTexts: Map<string, string>;
   /** Each file's own `--! styles` data styles, by URL. */
   stylesByUrl: Map<string, DataStyles>;
   /** The sha256 of each notebook's text, by `urlKey`; kept out of `texts` so no digest-keyed serving decision reads it. */
   notebookShas: Map<string, string>;
   /**
    * The load's translations, by URL as Malloy spells it; give each model a
    * ModelCacheView over them.
    */
   models: Map<string, CachedModel>;
   /**
    * The `urlKey` of every package model another package file imports, filled
    * in by compileOrder. Only these are kept in `models`.
    */
   imported: Set<string>;
   /** Translations stored, and handed to importers, during the load. */
   stats: { stored: number; reused: number };
   /**
    * The text source-level refusal left each file it edited, by
    * {@link urlKey} (source_refusal.ts): read in place of the file, by the
    * file's own recompile and by every importer after it. Each also stands in
    * `compiledTexts`, which the IR's locations index.
    */
   edits: Map<string, string>;
   /** Every name source-level refusal removed from a file of this load. */
   refusedNames: Set<string>;
}

export function jobFiles(inner: TextReader): JobFiles {
   const texts = new Map<string, string>();
   const compiledTexts = new Map<string, string>();
   const stylesByUrl = new Map<string, DataStyles>();
   const reads = new Map<string, Promise<string>>();
   const edits = new Map<string, string>();
   const reader: TextReader = {
      readURL: (url: URL): Promise<string> => {
         const key = url.toString();
         const edited = edits.get(urlKey(key));
         if (edited !== undefined) return Promise.resolve(edited);
         let read = reads.get(key);
         if (!read) {
            read = (async () => {
               const contents = await inner.readURL(url);
               // The file's own text, never a rewrite of it; a rewrite is
               // kept apart, for slicing the IR's locations out of.
               const own = inner.original?.(url) ?? contents;
               texts.set(key, own);
               if (own !== contents) compiledTexts.set(key, contents);
               stylesByUrl.set(
                  key,
                  await dataStylesForFile(key, contents, inner as URLReader),
               );
               return contents;
            })();
            reads.set(key, read);
            // A failed read is not kept, so the next asker retries it.
            read.catch(() => reads.delete(key));
         }
         return read;
      },
   };
   return {
      reader,
      texts,
      compiledTexts,
      stylesByUrl,
      notebookShas: new Map<string, string>(),
      models: new Map<string, CachedModel>(),
      imported: new Set<string>(),
      stats: { stored: 0, reused: 0 },
      edits,
      refusedNames: new Set<string>(),
   };
}

/**
 * One spelling of a file URL, for telling whether two spellings name the same
 * file. A file is read under the URL's encoded form
 * (`my%20models/b%C3%A4se.malloy`), while a modelDef's `dependencies`, and an
 * importer asking for a translation, name it decoded (`my models/bäse.malloy`).
 */
export function urlKey(url: string): string {
   try {
      return new URL(url).href;
   } catch {
      return url;
   }
}

const sameUrl = (a: string, b: string) => a === b || urlKey(a) === urlKey(b);

/** A URL as Malloy names an import: decoded (see urlKey). */
function decodedUrl(url: string): string {
   try {
      return decodeURI(url);
   } catch {
      return url;
   }
}

/**
 * The load's model cache as one model's compile sees it: every import comes
 * from the shared cache, but never the model's own file. So each model is
 * translated itself and keeps its own problems (a model Malloy returns from
 * its cache carries none), and the compile order only decides how much is
 * reused, never what a model reports.
 *
 * The cache holds and hands out copies, so no two compiles share an object, as
 * when each model had a Runtime of its own. Both directions matter: the
 * translator writes into the model it imports (it records each source's
 * `#@ persist` flag on the imported model's registry entry), and a model's own
 * result goes on to be served and worked on after its compile.
 *
 * Only a package model that another package file imports is kept. A root
 * nothing imports (a root `index.malloy`, a report) would never be read back,
 * and is often the package's largest. A file that is not a package model (an
 * import from outside the package, a dotfile) is translated by each importer,
 * so each importer reports its problems: one cached by
 * its first importer would report them nowhere if that importer then failed.
 * That costs reuse: a package built around a shared file outside its models
 * (a `.lib/` dotfile imported by many models) translates it once per
 * importer.
 *
 * It keeps its own store rather than a Malloy `CacheManager`: within a load
 * the files cannot change, so the `CacheManager`'s invalidation checks (a
 * re-read and hash of every dependency on each hit) have nothing to catch.
 *
 * The store is keyed by the URL exactly as Malloy spells it, as a
 * `CacheManager` is. A translation carries its URL's spelling in its source
 * IDs, locations and registry keys, and Malloy translates a model compiled as
 * itself under its encoded URL (`my%20models/b%C3%A4se.malloy`) but an import
 * under its decoded one (`my models/bäse.malloy`). Where the two differ, the
 * model's own translation would give an importer a different modelDef than
 * translating the import itself does, so it is not served for the import.
 * Malloy also stores each newly translated import under the spelling
 * importers ask for, so for such a path the first importer's translation is
 * the one the later importers reuse, and the model's own translation, which
 * no importer can ask for, is not stored at all.
 */
export class ModelCacheView extends CacheManager {
   constructor(
      private readonly files: Pick<JobFiles, "models" | "imported" | "stats">,
      private readonly ownUrl: string,
   ) {
      super(new InMemoryModelCache());
   }

   override async getCachedModelDef(
      ...[, url]: Parameters<CacheManager["getCachedModelDef"]>
   ): ReturnType<CacheManager["getCachedModelDef"]> {
      if (sameUrl(url, this.ownUrl)) return undefined;
      const hit = this.files.models.get(url);
      if (!hit) return undefined;
      this.files.stats.reused++;
      return {
         modelDef: structuredClone(hit.modelDef),
         invalidationKeys: { ...hit.invalidationKeys },
      };
   }

   override async setCachedModelDef(
      ...[url, cached]: Parameters<CacheManager["setCachedModelDef"]>
   ): ReturnType<CacheManager["setCachedModelDef"]> {
      if (!this.files.imported.has(urlKey(url))) return false;
      // Importers ask for an import decoded, so the model's own translation,
      // stored under an encoded spelling that differs, would never be read.
      if (sameUrl(url, this.ownUrl) && decodedUrl(url) !== url) return false;
      this.files.models.set(url, {
         modelDef: structuredClone(cached.modelDef),
         invalidationKeys: { ...cached.invalidationKeys },
      });
      this.files.stats.stored++;
      return true;
   }
}

/**
 * The texts a model's own compile read, by file path: its file and the files
 * it imports, as the compiler was handed them (a re-rooted file's rewrite,
 * which the IR's locations index). The entity plan splits each one into
 * lines, so it is given only these rather than every file the load read.
 */
export function modelFileTexts(
   files: Pick<JobFiles, "texts" | "compiledTexts">,
   modelUrl: string,
   dependencies: unknown,
): Map<string, string> {
   const byPath = new Map<string, string>();
   for (const url of [modelUrl, ...importReadOrder(dependencies)]) {
      const key = urlKey(url);
      const text = files.compiledTexts.get(key) ?? files.texts.get(key);
      if (text !== undefined && key.startsWith("file:")) {
         byPath.set(fileURLToPath(key), text);
      }
   }
   return byPath;
}

/**
 * The sha256 of every `file:` text the load read, by {@link urlKey}: what each
 * compile read, failed ones included (first read wins, so every model of one
 * load reads the same text). See `LoadPackageResult.fileDigests`.
 */
export function fileTextDigests(
   files: Pick<JobFiles, "texts">,
): Record<string, string> {
   const digests: Record<string, string> = {};
   for (const [url, text] of files.texts) {
      const key = urlKey(url);
      if (!key.startsWith("file:")) continue;
      digests[key] = createHash("sha256").update(text).digest("hex");
   }
   return digests;
}

/**
 * The {@link urlKey} of every file a compiled model read: its own file and
 * each file it imports, transitively (`modelDef.dependencies`).
 */
export function modelReadKeys(
   modelUrl: string,
   dependencies: unknown,
): string[] {
   return [modelUrl, ...importReadOrder(dependencies)].map(urlKey);
}

/**
 * A model's data styles as a Runtime of its own accumulated them from every
 * file it read: its own file first, then its imports in the order Malloy
 * read them, later files winning.
 */
export function dataStylesForModel(
   files: JobFiles,
   modelUrl: string,
   dependencies: unknown,
): DataStyles {
   let styles: DataStyles = {};
   for (const url of [modelUrl, ...importReadOrder(dependencies)]) {
      styles = { ...styles, ...(files.stylesByUrl.get(urlKey(url)) ?? {}) };
   }
   return styles;
}

/**
 * The files in a modelDef's `dependencies` tree (`{url: subtree}`) in the
 * order a compile with no cache reads them. Malloy asks for all of a file's
 * unread imports at once, then steps into each import in turn and finishes
 * its whole subtree before the next (`ImportsAndTablesStep` in
 * `lang/parse-malloy`): a pre-order walk that lists a node's imports before
 * descending into them, reading each URL and descending into each file once.
 * This models Malloy's internals; the pool and load-shapes specs pin it
 * against real loads.
 */
export function importReadOrder(tree: unknown): string[] {
   const order: string[] = [];
   const seen = new Set<string>();
   const descended = new Set<string>();
   const visit = (node: unknown): void => {
      if (!node || typeof node !== "object") return;
      const entries = Object.entries(node as Record<string, unknown>);
      for (const [url] of entries) {
         if (!seen.has(url)) {
            seen.add(url);
            order.push(url);
         }
      }
      for (const [url, sub] of entries) {
         if (descended.has(url)) continue;
         descended.add(url);
         visit(sub);
      }
   };
   visit(tree);
   return order;
}

const IMPORT_RE =
   /^\s*import\s+(?:\{[^}]*\}\s+from\s+)?(?:"([^"]+)"|'([^']+)')/gim;

/** The order a load compiles its models in; see compileOrder. */
export interface CompileOrder {
   /**
    * Each model's package imports it waits for before compiling, so their
    * translations are in the cache when it asks: every import in a lower
    * level. Notebooks wait for nothing.
    */
   waitsOn: Map<string, string[]>;
   /** The `.malloy` models by level (imports first), then the notebooks. */
   levels: string[][];
}

/**
 * The package's models in compile order: every package `.malloy` file a
 * model imports sits in an earlier level, and a model waits only for those,
 * so its imports' translations are cached before it asks for them while
 * everything else (warehouse schema fetches included) overlaps as it used
 * to. A model waits only on lower levels, so a cycle cannot hold a load; a
 * cycle, or an import this scan misses, costs only reuse (see
 * ModelCacheView). The URL of every package file another one imports is
 * added to `imported`.
 */
export async function compileOrder(
   packagePath: string,
   modelPaths: string[],
   reader: TextReader,
   imported: Set<string> = new Set(),
): Promise<CompileOrder> {
   const malloy = modelPaths.filter((p) => p.endsWith(MODEL_FILE_SUFFIX));
   const inPackage = new Set(malloy);
   const imports = new Map<string, string[]>();
   for (const modelPath of malloy) {
      const url = pathToFileURL(path.join(packagePath, modelPath));
      let text = "";
      try {
         text = await reader.readURL(url);
      } catch {
         // The model's compile reports it.
      }
      const deps: string[] = [];
      for (const match of text.matchAll(IMPORT_RE)) {
         const target = match[1] ?? match[2];
         if (!target) continue;
         try {
            const resolved = new URL(target, url);
            if (resolved.protocol !== "file:") continue;
            // Spelled as the worker lists model paths: `/` on every platform.
            const rel = path
               .relative(packagePath, fileURLToPath(resolved))
               .replace(/\\/g, "/");
            if (inPackage.has(rel)) {
               deps.push(rel);
               imported.add(urlKey(resolved.href));
            }
         } catch {
            // Not a path this scan understands.
         }
      }
      imports.set(modelPath, deps);
   }
   const level = new Map<string, number>();
   const visiting = new Set<string>();
   const levelOf = (modelPath: string): number => {
      const known = level.get(modelPath);
      if (known !== undefined) return known;
      if (visiting.has(modelPath)) return 0; // A cycle; Malloy reports it.
      visiting.add(modelPath);
      let mine = 0;
      for (const dep of imports.get(modelPath) ?? []) {
         mine = Math.max(mine, levelOf(dep) + 1);
      }
      visiting.delete(modelPath);
      level.set(modelPath, mine);
      return mine;
   };
   const levels: string[][] = [];
   const waitsOn = new Map<string, string[]>();
   for (const modelPath of malloy) {
      const mine = levelOf(modelPath);
      (levels[mine] ??= []).push(modelPath);
      waitsOn.set(
         modelPath,
         (imports.get(modelPath) ?? []).filter((dep) => levelOf(dep) < mine),
      );
   }
   const rest = modelPaths.filter((p) => !p.endsWith(MODEL_FILE_SUFFIX));
   for (const modelPath of rest) waitsOn.set(modelPath, []);
   return {
      waitsOn,
      levels: [
         ...levels.filter((l) => l !== undefined && l.length > 0),
         ...(rest.length > 0 ? [rest] : []),
      ],
   };
}
