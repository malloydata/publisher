// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The declaring-file overlay both router legs that compile a caller's text
 * over a stored table share: the persisted-view leg (`view_variants.ts`) and
 * the `#(rollup)` rollup leg (`rollup_variants.ts`).
 *
 * The queried source is redeclared IN AN OVERLAY OF ITS OWN DECLARING FILE,
 * over the stored table, so it keeps the author's `sourceID`, with the
 * source's entry-point gates written on it as note lines ({@link gateLines}):
 * every gate the governor keys on that source (by name, then by `sourceID`)
 * finds its graft target in the variant, exactly as the served copy keeps it
 * by re-rooting the author's own file (route then govern). The file's
 * other names come from a copy of it (`<file><copySuffix>`), and the query
 * model imports every name of the author's model from its declaring file,
 * the redeclared source from the overlay.
 *
 *     // <declaring file>, overlaid
 *     import { customers, REGION } from "orders.malloy<copySuffix>"
 *     <the leg's stored-table declaration>
 *     #(access_filter) region = $REGION        // the source's gates
 *     source: orders is <stored> extend { … }
 *
 * The author's files are read with every source-level `#@` line blanked
 * (`persist_blanking.ts`), so nothing in the variant chains onto another
 * persisted table.
 */

import { parseSourceID } from "../../core/source_identity";
import { modelDefOf } from "../../model/ir/compiled_model";
import {
   MalloyError,
   type ModelDef,
   type ModelMaterializer,
} from "@malloydata/malloy";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import type { GraftRuntime } from "../../governance/gate_classification";
import { collectEntryPointGates } from "../../governance/gate_classification";
import { doubleQuotedString, identifier } from "../../core/malloy_text";
import type { ModelConnectionInput } from "../../model/model_runtime";
import { overlayKey } from "../../core/overlay_key";
import { applyEdits, importRewrites } from "../text/declaration_text";
import { SourceMap } from "../text/source_map";
import type { GeneratedFiles } from "../text/generated_files";
import { servedPackageFiles } from "../text/package_files";
import { authorNameImports, relativeImport } from "./author_imports";
import { compileFile } from "../../core/compile_root";

/** A variant compiled over the author's declaring file. */
interface CompiledDeclaringFileVariant {
   materializer?: ModelMaterializer;
   modelDef?: ModelDef;
   /** The runtime the variant compiled in, which a graft on it reloads through. */
   runtime?: GraftRuntime;
   error?: string;
   /**
    * For an error of the compile: the lines of the leg's declaration it is
    * at, from 0. Absent when none is in the declaration, or one is beside it
    * in its file.
    */
   errorLines?: number[];
}

/** What the leg's declaration callback is handed. */
interface DeclaringFileContext {
   /** The declaring file's URL (its overlay key is where the variant lives). */
   declaringURL: URL;
   /** The copy of the declaring file, holding its other names. */
   copyURL: URL;
   /** The copy's basename, for an `import` beside the declaring file. */
   copyName: string;
   /**
    * The redeclared source's name in its declaring file; empty for a variant
    * that redeclares no source (only {@link compileDeclaringFileVariant}'s
    * `alsoRedeclared` names).
    */
   sourceName: string;
   /**
    * The source's gates, as note lines ending in a newline, to write right
    * before its `source:` statement (empty for an ungated source).
    */
   gates: string;
   /**
    * Add a generated file to the overlay (a build companion), by URL. A file
    * that imports the declaring file's names should import them from the copy.
    */
   addFile(url: URL, text: string): void;
   /** An author file's text, its source-level `#@` lines blanked. */
   authorText(url: URL): Promise<string | undefined>;
}

/**
 * Compile a variant of the author's model in which the source `sourceID`
 * names is redeclared by `declare` in an overlay of its declaring file, and
 * load the query model (`queryModelURL`) that imports the author's model's
 * names. `declare` returns the overlay's declarations (after the copy's names
 * are imported), the redeclared source among them, or an error.
 */
export async function compileDeclaringFileVariant(args: {
   packagePath: string;
   modelPath: string;
   /** The package's own connections: what the author's files are read with. */
   packageConfig: ModelConnectionInput;
   /** The connections the variant compiles with (a destination's included). */
   config: ModelConnectionInput;
   modelDef: ModelDef;
   /** The texts `modelDef` compiled from, when the version kept them. */
   compiledTexts: ReadonlyMap<string, string> | undefined;
   /**
    * The redeclared source's `sourceID` (the author's). Absent for a variant
    * that redeclares only `alsoRedeclared` names, in `declaringURL`.
    */
   sourceID?: string;
   /** The declaring file's URL, when no `sourceID` names it. */
   declaringURL?: string;
   /**
    * Other names the declaring file declares that the overlay redeclares too
    * (a named query over the redeclared source), so neither the overlay nor
    * the query model imports them from the copy.
    */
   alsoRedeclared?: readonly string[];
   /**
    * The author's model's other names for the source that `sourceID` names, in any
    * file, which then read what is redeclared too.
    */
   otherNames?: ReadonlySet<string>;
   /**
    * Names the declaration adds to the overlay that the query model must see
    * as well (a generated source a redeclared query names).
    */
   alsoExported?: readonly string[];
   /** Appended to the declaring file's path to name its copy. */
   copySuffix: string;
   /**
    * The file that declares the named query the caller runs. When it is the
    * author's model, that file keeps reading the overlay, so the query reads
    * the redeclared source.
    */
   calledQueryURL?: string;
   /** The query model's URL, beside the author's model. */
   queryModelURL: URL;
   /** The `##!` line both generated files start with. */
   flags: string;
   declare(
      ctx: DeclaringFileContext,
   ): string | { error: string } | Promise<string | { error: string }>;
}): Promise<CompiledDeclaringFileVariant> {
   const { packagePath, modelPath, packageConfig, modelDef } = args;
   const declared =
      args.sourceID !== undefined
         ? declaringFileOf(args.sourceID, args.copySuffix)
         : args.declaringURL !== undefined
           ? declaringFileAt("", args.declaringURL, args.copySuffix)
           : { error: "no declaring file" };
   if ("error" in declared) return declared;
   const { declaringURL, copyURL, copyName } = declared;
   const modelFile = compileFile(modelPath);
   // As the served model read its files (a broken save since is not read).
   const authorFiles = servedPackageFiles(
      packagePath,
      modelPath,
      packageConfig,
      args.compiledTexts,
   );
   // The author's files with source-level `#@` lines blanked, the declaring
   // file's under the copy.
   const blanked = await authorFiles.blanked(modelDef);
   if (!blanked) return { error: "a source-level #@ line not set aside" };
   const overlay = new Map<string, string>();
   for (const [url, text] of blanked) {
      if (url !== overlayKey(declaringURL)) overlay.set(url, text);
   }
   const declaringText =
      blanked.get(overlayKey(declaringURL)) ??
      (await authorFiles.readIfAny(declaringURL.href));
   if (declaringText === undefined) return { error: "unreadable source" };
   overlay.set(copyURL.href, declaringText);
   // The copy's own names, to import into the declaring file's overlay.
   const copyNames = await namesDeclaredIn(authorFiles, overlay, copyURL);
   let gates = "";
   try {
      if (args.sourceID !== undefined) {
         gates = gateLines(modelDef, args.sourceID);
      }
   } catch (error) {
      return { error: error instanceof Error ? error.message : String(error) };
   }
   const source = declared.name;
   const redeclared = new Set([
      ...(source !== "" ? [source] : []),
      ...(args.alsoRedeclared ?? []),
   ]);
   // The files this variant writes at an author file's URL, from the text
   // the compile read: read as written, so a file an extract's compile
   // re-roots is not refused as an edit of it.
   const written = new Set<string>([overlayKey(declaringURL)]);
   for (const importer of await retargetImporters({
      namesModel: modelDef,
      modelFile,
      redeclared,
      declaringURL,
      copyURL,
      overlay,
      authorFiles,
      ...(args.calledQueryURL !== undefined
         ? { calledQueryURL: args.calledQueryURL }
         : {}),
   })) {
      written.add(overlayKey(importer));
   }
   const declaration = await args.declare({
      declaringURL,
      copyURL,
      copyName,
      sourceName: source,
      gates,
      addFile: (url, text) => overlay.set(url.href, text),
      authorText: async (url) =>
         blanked.get(overlayKey(url)) ??
         (await authorFiles.readIfAny(url.href)),
   });
   if (typeof declaration !== "string") return declaration;
   const others = copyNames.names.filter((n) => !redeclared.has(n));
   const importOthers = importLine(others, copyName);
   // Exported again, so a file that imports the declaring file whole (an
   // `index.malloy` re-exporting its sources) still sees every source and
   // query the author's file declares, not only the redeclared one.
   const reexported = [
      ...others.filter((n) => !copyNames.givens.has(n)),
      ...(args.alsoExported ?? []),
   ];
   const exportAll =
      reexported.length > 0
         ? `export { ${[...redeclared, ...reexported].map((n) => identifier(n)).join(", ")} }\n`
         : "";
   const before = `${args.flags}
${importOthers}
`;
   overlay.set(
      declaringURL.href,
      `${before}${declaration}
${exportAll}`,
   );
   overlay.set(
      args.queryModelURL.href,
      queryModelText(args, { declaringURL, copyURL, source, redeclared }),
   );
   let compiled;
   try {
      compiled = await servedPackageFiles(
         packagePath,
         modelPath,
         args.config,
         args.compiledTexts,
         written,
      ).compile(args.queryModelURL, overlay);
   } catch (error) {
      if (!(error instanceof MalloyError)) throw error;
      const errorLines = linesWithin(declaration, error.problems, {
         url: declaringURL,
         firstLine: lineBreaksIn(before),
      });
      return { error: error.message, ...(errorLines ? { errorLines } : {}) };
   }
   const { runtime, materializer, model } = compiled;
   return {
      materializer,
      modelDef: modelDefOf(model as unknown as { _modelDef: ModelDef }),
      runtime: runtime as unknown as GraftRuntime,
   };
}

/**
 * The query model: the author's model's names, each from the file that declares it
 * (the redeclared source from its declaring file's overlay).
 */
function queryModelText(
   args: Parameters<typeof compileDeclaringFileVariant>[0],
   {
      declaringURL,
      copyURL,
      source,
      redeclared,
   }: {
      declaringURL: URL;
      copyURL: URL;
      source: string;
      redeclared: ReadonlySet<string>;
   },
): string {
   const imports = authorNameImports(
      args.modelDef,
      args.queryModelURL,
      pathToFileURL(compileFile(args.modelPath)).href,
      {
         // Seen from the overlay instead (see alsoExported).
         skip: new Set(args.alsoExported ?? []),
         ...(args.otherNames && {
            otherNames: {
               names: args.otherNames,
               url: declaringURL.href,
               source,
            },
         }),
         redirect: {
            from: overlayKey(declaringURL),
            to: copyURL.href,
            keep: redeclared,
         },
      },
   );
   const extra = importLine(
      args.alsoExported ?? [],
      relativeImport(args.queryModelURL, declaringURL.href) ?? "",
   );
   return `${args.flags}
${imports}
${extra}`;
}

function importLine(names: readonly string[], file: string): string {
   return names.length > 0
      ? `import { ${names.map((n) => identifier(n)).join(", ")} } from ${doubleQuotedString(file)}\n`
      : "";
}

export function lineBreaksIn(text: string): number {
   return text.split("\n").length - 1;
}

/**
 * The lines of `text` the errors are at, or undefined when there is none, or
 * one is in the rest of its file. One in another file is left out: a file
 * that imports this one fails with it, since a file in error gives no names.
 */
function linesWithin(
   text: string,
   problems: MalloyError["problems"],
   at: { url: URL; firstLine: number },
): number[] | undefined {
   const lines: number[] = [];
   for (const { severity, at: place } of problems) {
      if (severity !== "error") continue;
      if (!place) return undefined;
      if (overlayKey(place.url) !== overlayKey(at.url)) continue;
      const line = place.range.start.line - at.firstLine;
      if (line < 0 || line > lineBreaksIn(text)) return undefined;
      lines.push(line);
   }
   return lines.length > 0 ? lines : undefined;
}

/**
 * Every other author file that imports the declaring file reads its copy,
 * so a declaration there (a sibling extension of the redeclared source that
 * reads a column the stored table lacks) compiles as the author's model
 * does, and only the query model's run target reads the stored table. The
 * author's model is left alone when it exports a redeclared name: the query
 * model imports that name from it, and when it declares the named query the
 * caller runs: the query model imports that query from it. A sibling
 * declaration there that the stored table cannot serve then fails the
 * variant's compile, and the query answers live. Each retargeted file is
 * set in `overlay`; returns their URLs.
 */
async function retargetImporters(args: {
   namesModel: ModelDef;
   modelFile: string;
   redeclared: ReadonlySet<string>;
   declaringURL: URL;
   copyURL: URL;
   overlay: Map<string, string>;
   authorFiles: GeneratedFiles;
   calledQueryURL?: string;
}): Promise<URL[]> {
   const { namesModel, redeclared, declaringURL, copyURL, overlay } = args;
   const exported = new Set(
      (namesModel as { exports?: string[] }).exports ?? [],
   );
   const modelHref = overlayKey(pathToFileURL(args.modelFile));
   const calledInModel =
      args.calledQueryURL !== undefined &&
      overlayKey(args.calledQueryURL) === modelHref;
   const retargetedURLs: URL[] = [];
   for (const importer of importersOf(namesModel, declaringURL)) {
      // `importersOf` returns only the model file (its edges are the root
      // file's own imports). Were it widened to follow the import tree, this
      // exemption would have to cover every file on the caller's import path
      // from the called query's file down to the declaring file, or a named
      // query read through an intermediate file would answer live again.
      if (
         overlayKey(importer) === modelHref &&
         (calledInModel || [...redeclared].some((n) => exported.has(n)))
      ) {
         continue;
      }
      const text =
         overlay.get(overlayKey(importer)) ??
         (await args.authorFiles.readIfAny(importer.href));
      if (text === undefined) continue;
      const retargeted = importsRetargeted(
         text,
         importer,
         declaringURL,
         copyURL,
      );
      if (retargeted !== undefined) {
         overlay.set(importer.href, retargeted);
         retargetedURLs.push(importer);
      }
   }
   return retargetedURLs;
}

/**
 * Which file a variant of the source `sourceID` names redeclares it in: its
 * declaring file (a local file, from the `sourceID`), and the copy of it
 * (`<file><copySuffix>`) that holds the file's other names. An error when the
 * `sourceID` names no declaring file, or one that is not a local file.
 */
export function declaringFileOf(
   sourceID: string,
   copySuffix: string,
): DeclaringFile {
   const declared = parseSourceID(sourceID);
   if (!declared) return { error: "no declaring file" };
   return declaringFileAt(declared.name, declared.url, copySuffix);
}

type DeclaringFile =
   | { error: string }
   | { name: string; declaringURL: URL; copyURL: URL; copyName: string };

/** {@link declaringFileOf} for a file named by its URL, declaring `name`. */
function declaringFileAt(
   name: string,
   url: string,
   copySuffix: string,
): DeclaringFile {
   let declaringFile: string;
   try {
      declaringFile = fileURLToPath(url);
   } catch {
      return { error: "not a local file" };
   }
   const declaringURL = pathToFileURL(declaringFile);
   const copyURL = pathToFileURL(`${declaringFile}${copySuffix}`);
   const copyName = path.basename(fileURLToPath(copyURL));
   return { name, declaringURL, copyURL, copyName };
}

/**
 * The names a file declares (its sources, queries and givens), compiled on
 * its own, with which of them are givens.
 */
async function namesDeclaredIn(
   files: GeneratedFiles,
   overlay: ReadonlyMap<string, string>,
   url: URL,
): Promise<{ names: string[]; givens: ReadonlySet<string> }> {
   const { model } = await files.compile(url, overlay);
   const def = modelDefOf(model as unknown as { _modelDef: ModelDef });
   const names = new Set<string>();
   for (const [name, entry] of Object.entries(def.contents ?? {})) {
      const located = entry as { location?: { url?: unknown } };
      // Declared in the file itself, not imported into it.
      if (located.location?.url === url.href) names.add(name);
   }
   const givens = new Set<string>();
   for (const given of Object.values(def.givens ?? {})) {
      const g = given as { name?: unknown; location?: { url?: unknown } };
      if (typeof g.name === "string" && g.location?.url === url.href) {
         names.add(g.name);
         givens.add(g.name);
      }
   }
   return { names: [...names].sort(), givens };
}

/**
 * The author files that import `declaringURL` directly, by the model's import
 * edges, the declaring file itself left out.
 */
function importersOf(modelDef: ModelDef, declaringURL: URL): URL[] {
   const to = overlayKey(declaringURL);
   const out = new Map<string, URL>();
   const imports =
      (
         modelDef as {
            imports?: { importURL?: unknown; location?: { url?: unknown } }[];
         }
      ).imports ?? [];
   for (const i of imports) {
      const from = i.location?.url;
      if (typeof from !== "string" || typeof i.importURL !== "string") continue;
      if (overlayKey(i.importURL) !== to || overlayKey(from) === to) continue;
      try {
         out.set(overlayKey(from), new URL(from));
      } catch {
         continue;
      }
   }
   return [...out.values()];
}

/**
 * `text`, the file at `fileURL`, with each import of `declaringURL` pointed at
 * `copyURL`. Undefined when nothing is rewritten or the text does not lex.
 */
function importsRetargeted(
   text: string,
   fileURL: URL,
   declaringURL: URL,
   copyURL: URL,
): string | undefined {
   const to = overlayKey(declaringURL);
   const copy = relativeImport(fileURL, copyURL.href);
   if (copy === undefined) return undefined;
   const edits = importRewrites(text, (written) => {
      let resolved: string;
      try {
         resolved = new URL(written, fileURL).href;
      } catch {
         return undefined;
      }
      return overlayKey(resolved) === to ? copy : undefined;
   });
   if (!edits || edits.length === 0) return undefined;
   return applyEdits(text, edits);
}

/** The routes a row-level gate is written on. */
const GATE_ROUTES = new Set(["authorize", "access_filter"]);

/**
 * The source's entry-point gates (the governor's walk: own, inherited, a
 * derivation's base), as note lines for the variant's source, so `govern()`
 * finds them there. Throws when one cannot be written as a single line:
 * the variant is then not compiled and the stored table not read.
 */
function gateLines(modelDef: ModelDef, sourceID: string): string {
   const def = SourceMap.of(modelDef).node(sourceID)?.def;
   if (!def) return "";
   const lines: string[] = [];
   for (const entry of collectEntryPointGates(def as never, modelDef)) {
      if (!GATE_ROUTES.has(entry.route)) {
         throw new Error(`unknown gate route ${entry.route}`);
      }
      for (const expr of entry.exprs) {
         if (expr.includes("\n")) throw new Error("a multi-line gate");
         lines.push(
            entry.route === "authorize"
               ? `#(authorize) ${expr}`
               : `#(access_filter) ${expr}`,
         );
      }
   }
   return lines.map((l) => `${l}\n`).join("");
}
