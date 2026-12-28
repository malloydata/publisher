// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   MalloyError,
   type LogMessage,
   type ModelDef,
   type ModelMaterializer,
} from "@malloydata/malloy";
import {
   AccessDeniedError,
   OffSurfaceError,
   UnparseableTextError,
} from "../../errors";
import {
   buildReportManifest,
   compileTileGivens,
   normalizeTileExpression,
   readReportModelFacts,
   readDocumentTileExpressions,
   type ServedReportManifest,
} from "../reports/report_manifest";
import { gateGivenSource } from "../governance/given";
import {
   buildDerivationBaseMap,
   scanIdentifiers,
   stripMalloyCommentsAndLiterals,
} from "../core/query_text";
import { problemInText } from "../core/text_span";
import {
   cellOffsets,
   cellsUnreadableProblem,
   isNotebookReaderError,
   parseNotebookText,
   readNotebookCells,
   type NotebookCellSpan,
} from "../reports/notebook";
import { extractSourcesFromModelDef } from "../model/source_extraction";
import {
   CELLS_REMOVED,
   CELLS_REMOVED_MESSAGE,
   LAYOUT_UNKNOWN,
   notebookLintProblems,
} from "../reports/notebook_lint";
import { readReportTagOfText, type ReportLayout } from "../reports/report";

/**
 * Compile of a document: caller-submitted text that carries a model-level
 * `## artifact` tag (a dashboard or a notebook), checked as a fragment on top
 * of its base model and answered with the document it describes.
 *
 * The cell reader and the manifest builder are the ones that serve a saved
 * document, so a document read here is the document the same text would be
 * once saved.
 *
 * AUTHORIZATION IS PER CELL AND PER TILE. A cell or tile whose source the caller
 * may not read is never handed to the compiler: its characters are blanked out of
 * the text that compiles, and it comes back `restricted` with no diagnostic.
 * Dropping the diagnostics of a cell the compiler did see would still leave the
 * rest of the answer (a "no such column" on a neighbor that reads a derived
 * source) to say what the gated source holds; not compiling it leaves nothing
 * to say. Restriction follows names: a name a restricted definition declares
 * taints every later cell and tile that mentions it.
 */

/** The decisions only the owning environment can make, passed in so this module stays a pure reader. */
export interface DocumentGates {
   /**
    * Throws AccessDeniedError when the caller may not read what `text` names;
    * NotQueryableError when that source is hidden. `definitions` is the
    * document's readable definition cells before `text`, so a name one of
    * them declares is not read as a name that does not exist.
    */
   text(text: string, definitions: string): Promise<void>;
   /** The compiled backstop: throws AccessDeniedError when the query actually reads a source the caller may not. */
   compiled(runnable: { getPreparedQuery(): Promise<unknown> }): Promise<void>;
   /** Throws NotQueryableError when `query`, or a join the document's definitions write, reaches a source off the package's query surface. */
   boundary(query: string, definitions: string): Promise<void>;
   /** The same check on the compiled query: the source it reads, which sees through a derivation the text hides, and the joins it carries. */
   boundaryCompiled(
      runnable: { getPreparedQuery(): Promise<unknown> },
      compiledSource: string | undefined,
      query: string,
      definitions: string,
   ): Promise<void>;
   /** Throws CompileRefusedError when `text` uses a construct append-scope text may not (a data root of its own). */
   constructs(text: string): Promise<void>;
   /** Throws CompileRefusedError when the text that compiles (restricted cells blanked) uses a construct append-scope text may not; run after every access check so a hidden source and an absent one answer alike. */
   document(text: string): Promise<void>;
   /** Throws NotQueryableError when `query` names a source a gated model keeps the caller from confirming, so a tile that does not compile reads the same for a hidden source and an absent one. */
   nameVisible(query: string, definitions: string): void;
}

export interface DocumentCell {
   type: "markdown" | "code";
   kind: "markdown" | "query" | "definition";
   text: string;
   markdown?: string;
   proseLines?: [number, number][];
   codeLine?: number;
   caption?: string;
   restricted?: boolean;
}

export interface CompiledDocument {
   layout: ReportLayout;
   manifest?: Omit<ServedReportManifest, "entryFile" | "path">;
   cells: DocumentCell[];
}

interface DocumentCompileResult {
   problems: LogMessage[];
   document?: CompiledDocument;
}

const DECLARATION =
   /\b(?:source|query)\s*:\s*(`(?:[^`\\]|\\.)*`|[\p{L}_][\p{L}\p{N}_]*)\s+is\b/giu;

/** Blank the given character ranges, keeping every newline so no line or column moves. */
export function blankSpans(
   text: string,
   cells: readonly NotebookCellSpan[],
): string {
   if (cells.length === 0) return text;
   // Offsets are UTF-16 units, so blank over the unit array.
   const units = text.split("");
   for (const cell of cells) {
      const span = cellOffsets.get(cell);
      // A cell with no recorded span cannot be blanked, and compiling it would run what the caller may not read.
      if (!span) throw new Error("restricted cell has no recorded span");
      const [start, end] = span;
      for (let i = start; i < end && i < units.length; i++) {
         if (units[i] !== "\n" && units[i] !== "\r") units[i] = " ";
      }
   }
   return units.join("");
}

/** The names a definition statement declares itself: `source: a is …` or `query: q is …`, never a field inside it. */
function declaredNames(text: string): Set<string> {
   const found = new Set<string>(buildDerivationBaseMap(text).keys());
   for (const match of stripMalloyCommentsAndLiterals(text).matchAll(
      DECLARATION,
   )) {
      const name = match[1];
      found.add(name.startsWith("`") ? name.slice(1, -1) : name);
   }
   return found;
}

/** The structRef name of a prepared query, the source Malloy actually reads. */
function readsSource(prepared: unknown): string | undefined {
   const ref = (prepared as { _query?: { structRef?: unknown } })._query
      ?.structRef;
   if (typeof ref === "string") return ref;
   const named = ref as { as?: string; name?: string } | undefined;
   return named?.as || named?.name;
}

async function denied(
   gates: DocumentGates,
   text: string,
   definitions: string,
): Promise<boolean> {
   try {
      await gates.text(text, definitions);
      return false;
   } catch (error) {
      if (error instanceof AccessDeniedError) return true;
      throw error;
   }
}

function tileProblem(
   expression: string,
   reason: string,
   cause: "parse" | "compile",
): LogMessage {
   return {
      code: "report-tile-compile-failed",
      severity: "error",
      message:
         `Tile "${expression}" ${cause === "parse" ? "could not be parsed" : "does not compile"}: ${reason.replace(/\.?\s*$/, ".")} ` +
         `Fix: write the tile as one query over a source and a view, such as \`source -> view\` or \`source -> { group_by: field }\`.`,
   } as LogMessage;
}

function problemLine(problem: LogMessage): number | undefined {
   const line = (problem as { at?: { range?: { start?: { line?: number } } } })
      .at?.range?.start?.line;
   return line === undefined ? undefined : line + 1;
}

/**
 * The lint's `report-cells-removed` finding for text whose tag is the retired
 * cell format, at the tag's line: append scope skips the lint, and the file and
 * package scopes report the same finding through it. Read at a fixed eligible
 * path, since the tag alone decides it.
 */
function cellsRemovedProblems(source: string): LogMessage[] {
   const problems = notebookLintProblems("document.malloy", source, "").filter(
      // A tag naming an unknown layout is reported as that instead (`report.ts`).
      (problem) =>
         problem.code === CELLS_REMOVED || problem.code === LAYOUT_UNKNOWN,
   );
   return problems.length > 0
      ? problems
      : [
           {
              code: CELLS_REMOVED,
              severity: "error",
              message: CELLS_REMOVED_MESSAGE,
           } as LogMessage,
        ];
}

/**
 * Compile `source` as a document, or return undefined when it is not one (no
 * model-level artifact tag, or text the cell reader cannot read), in which case
 * the ordinary compile answers. A linear tag with no `tiles` is the retired cell
 * format, answered with its finding and no document.
 */
export async function compileDocument(input: {
   base: ModelMaterializer;
   source: string;
   modelName: string;
   gates: DocumentGates;
}): Promise<DocumentCompileResult | undefined> {
   const { base, source, modelName, gates } = input;
   const tag = readReportTagOfText(source);
   if (tag.status === "cells-removed")
      return { problems: cellsRemovedProblems(source) };
   if (tag.status !== "report") return undefined;
   const parse = parseNotebookText(source);
   if (isNotebookReaderError(parse)) return undefined;
   const read = readNotebookCells(parse, undefined, source);
   if (read.error) {
      return { problems: [cellsUnreadableProblem(read.error, "")] };
   }

   // Phase 1: decide every unit by its text, in file order so a restricted
   // definition taints what comes after it.
   const code = read.cells.filter((cell) => cell.type === "code");
   const restrictedCells = new Set<NotebookCellSpan>();
   const tainted = new Set<string>();
   const mentionsTainted = (text: string) =>
      tainted.size > 0 &&
      [...scanIdentifiers(text)].some((name) => tainted.has(name));
   // The definition cells read so far, which a later cell may run by name.
   const readDefinitions: string[] = [];
   for (const cell of code) {
      if (
         mentionsTainted(cell.text) ||
         (await denied(gates, cell.text, readDefinitions.join("\n")))
      ) {
         restrictedCells.add(cell);
         if (cell.kind === "definition") {
            for (const name of declaredNames(cell.text)) tainted.add(name);
         }
      } else if (cell.kind === "definition") {
         readDefinitions.push(cell.text);
      }
   }
   // malloy-text: tile expressions are the document author's Malloy, compiled as written
   const tileExpressions = readDocumentTileExpressions(read.annotations);
   const restrictedTiles = new Set<string>();
   for (const expression of tileExpressions) {
      const text = `run: ${expression}`;
      if (
         mentionsTainted(text) ||
         (await denied(gates, text, readDefinitions.join("\n")))
      ) {
         restrictedTiles.add(normalizeTileExpression(expression));
      }
   }

   // The query surface is checked against the cells the caller may read, so a
   // document that compiles is one that runs and publishes on a curated package.
   // malloy-text: the document's definition cells, the author's Malloy as written
   const definitions = code
      .filter(
         (cell) => cell.kind === "definition" && !restrictedCells.has(cell),
      )
      .map((cell) => cell.text)
      .join("\n");
   // A tile expression is a string in the tag, so the construct gate that read
   // the submitted text as Malloy never saw it. Each readable tile is judged
   // here, after the definitions it may name, before anything compiles it.
   const unparsedTiles = new Set<string>();
   const tileProblems: LogMessage[] = [];
   for (const expression of tileExpressions) {
      const key = normalizeTileExpression(expression);
      if (restrictedTiles.has(key)) continue;
      try {
         await gates.constructs(`${definitions}\nrun: ${expression}`);
      } catch (error) {
         if (!(error instanceof UnparseableTextError)) throw error;
         // Nothing compiles it, so it is one tile that fails, not a refusal of the document.
         unparsedTiles.add(key);
         tileProblems.push(tileProblem(expression, error.detail, "parse"));
      }
   }

   const boundaryProblems: LogMessage[] = [];
   const checkBoundary = async (query: string, line: number | undefined) => {
      try {
         await gates.boundary(query, definitions);
      } catch (error) {
         // Only a refusal that explains itself is a problem; the generic one is the whole request's 404, so a gated model never tells a hidden name from an absent one.
         if (!(error instanceof OffSurfaceError)) throw error;
         boundaryProblems.push({
            code: "query-not-queryable",
            severity: "error",
            message: error.message,
            ...(line !== undefined && {
               at: {
                  url: "",
                  range: {
                     start: { line: line - 1, character: 0 },
                     end: { line: line - 1, character: 0 },
                  },
               },
            }),
         } as LogMessage);
      }
   };
   for (const cell of code) {
      if (cell.kind === "query" && !restrictedCells.has(cell)) {
         await checkBoundary(cell.text, cell.startLine);
      }
   }
   for (const expression of tileExpressions) {
      const key = normalizeTileExpression(expression);
      if (!restrictedTiles.has(key) && !unparsedTiles.has(key)) {
         await checkBoundary(`run: ${expression}`, undefined);
      }
   }
   if (boundaryProblems.length > 0) return { problems: boundaryProblems };

   // A definition's base is a name the caller names too: a gated model answers every one it cannot confirm with the same 404, before any compile problem could tell them apart.
   const readable = [
      ...code
         .filter((cell) => cell.kind === "query" && !restrictedCells.has(cell))
         .map((cell) => cell.text),
      ...tileExpressions
         .filter((expression) => {
            const key = normalizeTileExpression(expression);
            return !restrictedTiles.has(key) && !unparsedTiles.has(key);
         })
         .map((expression) => `run: ${expression}`),
   ];
   for (const query of readable.length > 0 ? readable : [""]) {
      gates.nameVisible(query, definitions);
   }

   // Phase 2: compile what the caller may read, as an extension of the base so
   // the base's own `run:` statements and `##` notes never join the document.
   const compiledText = blankSpans(source, [...restrictedCells]);
   // Definition cells compile with no restricted option, so this whole-text gate is the only thing refusing a data root or an import in one.
   await gates.document(compiledText);
   const extended = base.extendModel(compiledText);
   // Blanking keeps every offset, so a place in one text is it in the other.
   const inSource = problemInText(compiledText);
   let model: Awaited<ReturnType<typeof extended.getModel>>;
   try {
      model = await extended.getModel();
   } catch (error) {
      if (error instanceof MalloyError)
         return {
            problems: [
               ...tileProblems,
               ...error.problems.map((p) => inSource(p)),
            ],
         };
      throw error;
   }
   const modelDef: ModelDef = model._modelDef;
   const registry = modelDef.givens ?? {};
   const sources = extractSourcesFromModelDef(
      modelDef,
      [],
      undefined,
      model.modelAnnotations.texts(),
   ).sources;

   // Phase 3: the compiled backstop, for a name the text could not show.
   const settle = async (
      runnable: { getPreparedQuery(): Promise<unknown> },
      onDenied: () => void,
   ) => {
      try {
         await gates.compiled(runnable);
      } catch (error) {
         if (error instanceof AccessDeniedError) onDenied();
         else throw error;
      }
   };
   const compiledBoundary = async (
      runnable: { getPreparedQuery(): Promise<unknown> },
      prepared: unknown,
      query: string,
   ) => {
      try {
         await gates.boundaryCompiled(
            runnable,
            readsSource(prepared),
            query,
            definitions,
         );
      } catch (error) {
         if (!(error instanceof OffSurfaceError)) throw error;
         boundaryProblems.push({
            code: "query-not-queryable",
            severity: "error",
            message: error.message,
         } as LogMessage);
      }
   };
   for (const cell of code) {
      if (cell.kind !== "query" || restrictedCells.has(cell)) continue;
      // Restricted mode, so a construct the text gate could not see still cannot compile.
      const runnable = extended.loadRestrictedQuery(cell.text);
      let denied = false;
      await settle(runnable, () => {
         denied = true;
         restrictedCells.add(cell);
      });
      if (denied) continue;
      try {
         await compiledBoundary(
            runnable,
            await runnable.getPreparedQuery(),
            cell.text,
         );
      } catch (error) {
         if (!(error instanceof MalloyError)) throw error;
      }
   }
   const compiledTiles = await compileTileGivens(
      tileExpressions,
      { loadQuery: (text) => extended.loadRestrictedQuery(text) },
      (sourceName) => gateGivenSource(sources, sourceName),
      new Set([...restrictedTiles, ...unparsedTiles]),
      async (tile, prepared) => {
         let denied = false;
         await settle({ getPreparedQuery: async () => prepared }, () => {
            denied = true;
            restrictedTiles.add(normalizeTileExpression(tile));
         });
         if (!denied) {
            await compiledBoundary(
               { getPreparedQuery: async () => prepared },
               prepared,
               // malloy-text: a report tile's query, the author's Malloy, run as written
               `run: ${tile}`,
            );
         }
      },
      (tile, error) => {
         if (!(error instanceof MalloyError)) return;
         // malloy-text: a report tile's query, the author's Malloy, run as written
         gates.nameVisible(`run: ${tile}`, definitions);
         tileProblems.push(
            tileProblem(
               tile,
               error.problems.map((problem) => problem.message).join("; "),
               "compile",
            ),
         );
      },
   );
   if (boundaryProblems.length > 0) return { problems: boundaryProblems };

   const spans = [...restrictedCells];
   const problems = [
      ...tileProblems,
      ...model.problems.map((p) => inSource(p)),
   ].filter((problem) => {
      const line = problemLine(problem);
      return (
         line === undefined ||
         !spans.some((cell) => line >= cell.startLine && line <= cell.endLine)
      );
   });

   const slug = modelName.replace(/^.*\//, "").replace(/\.malloy$/, "");
   // Where the text would live decides nothing: its tags decide the layout.
   const path = `${slug}.malloy`;
   const facts = readReportModelFacts(
      path,
      modelDef,
      // A given renamed on import is declared under its old name and bound
      // under its new one (`model.givens`); both count.
      [
         ...model.givens.keys(),
         ...Object.values(registry).map((given) => given.name),
      ],
      new Map(
         sources.flatMap((entry) =>
            entry.name
               ? [
                    [
                       entry.name,
                       gateGivenSource(sources, entry.name) ?? [],
                    ] as const,
                 ]
               : [],
         ),
      ),
   );
   const manifest = buildReportManifest(
      { ...facts, compiledTileGivens: compiledTiles },
      { restrictedTiles },
   );
   // A report's cells are its definitions (imports, givens) only: the queries
   // are tiles, and a file's `run:` statements are never a report's content.
   const cells = read.cells
      .filter((cell) => cell.kind === "definition")
      .map((cell): DocumentCell => {
         const restricted = restrictedCells.has(cell);
         if (cell.kind === "markdown") {
            return { type: "markdown", kind: "markdown", text: cell.text };
         }
         return {
            type: "code",
            kind: cell.kind,
            text: cell.text,
            ...(cell.markdown !== undefined && { markdown: cell.markdown }),
            ...(cell.proseLines && { proseLines: cell.proseLines }),
            ...(cell.codeLine !== undefined && { codeLine: cell.codeLine }),
            ...(cell.caption !== undefined && { caption: cell.caption }),
            ...(restricted && { restricted: true }),
         };
      });
   if (!manifest) {
      // A grid tag with no tiles yet: no tile layout, only its definitions.
      return { problems, document: { layout: tag.layout, cells } };
   }
   const { entryFile: _entry, ...rest } = manifest;
   return {
      problems,
      document: {
         layout: manifest.layout,
         manifest: { ...rest, name: slug },
         cells,
      },
   };
}
