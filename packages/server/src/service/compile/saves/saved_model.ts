// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a save holds: a compiled model and what follows from it alone, or why its
 * text does not compile.
 *
 * Facts only. Nothing here may read a server setting, a policy or a database, or
 * differ between two compiles but for the names Malloy draws at random: any
 * version, package or environment with the same key is served from it. A fact
 * added here changes the fixed models of `compiler_output.spec.ts`, so servers
 * compile their models again.
 */

import {
   MalloyError,
   type InfoConnection,
   type LogMessage,
   type LookupConnection,
   type Model,
   type ModelDef,
   type ModelMaterializer,
   type Query,
   type Runtime,
} from "@malloydata/malloy";
import type { DataStyles } from "@malloydata/render";
import { fileURLToPath } from "url";
import { BadRequestError, ModelCompilationError } from "../../../errors";
import {
   ImportOutsidePackageError,
   importOutsidePackageProblem,
} from "../../../utils";
import {
   assertResultTagCopies,
   TagCopiesError,
} from "../../core/annotations/tag_copies";
import { parseMalloynb } from "../../deprecated/malloynb";
import {
   planModelFileEntities,
   type ModelEntitiesPlan,
} from "../../entities/plan";
import type { FilterDefinition } from "../../governance/filter";
import { gateGivenSource } from "../../governance/given";
import { needsImports } from "../../governance/needs_imports";
import {
   authorSqlInventory,
   type AuthorSqlInventory,
} from "../../model/author_sql_inventory";
import { compileFacts } from "../../model/compile_facts";
import {
   declaredTextsOf,
   type DeclaredTexts,
} from "../../model/declared_texts";
import { explainFewerColumns } from "../../model/fewer_columns_problem";
import { governsAccess } from "../../model/ir/array_query";
import { modelDefOfModel } from "../../model/ir/compiled_model";
import {
   modelAnnotationFindings,
   notebookAnnotationFindings,
} from "../../model/model_annotation_findings";
import { modelInfoOf } from "../../model/model_info";
import {
   extractCheckedModel,
   type CheckedModel,
} from "../../model/model_load_checks";
import {
   physicalTableReads,
   type PhysicalTableRead,
} from "../../model/physical_table_reads";
import { renderTagTargets } from "../../model/render_tag_targets";
import { translatorMalloyError } from "../../model/translator_error";
import { explainUnresolvedTables } from "../../model/unresolved_table_problem";
import {
   compileNotebookCells,
   type CompiledNotebookCell,
} from "../../model/model_notebook_cell";
import {
   compileTileGivens,
   factsReportTag,
   filterPublisherOwnedRenderLogs,
   normalizeTileExpression,
   reportFactsOf,
   reportReadingOf,
   type CompiledTileGivens,
   type ReportReading,
} from "../../reports/report_manifest";

/** A chart tag that is malformed or does nothing where it stands. */
interface ChartTagFinding {
   /** The query, or `source -> view`, that carries it. */
   subject: string;
   message: string;
   severity: "error" | "warn";
}

type Planned = Extract<ModelEntitiesPlan, { status: "planned" }>;

export interface SavedModel
   extends Pick<
      CheckedModel,
      "sources" | "queries" | "givens" | "sourceInfos"
   > {
   model: ModelDef;
   /** The text it was compiled from, which its locations point into. */
   text: string;
   styles: DataStyles;
   info: ReturnType<typeof modelInfoOf>;
   /** Each source's declared filters. */
   filters: [source: string, filters: FilterDefinition[]][];
   gateWarnings: CheckedModel["warnings"];
   /** The columns each entry point's access rule reads. */
   gateUsage: [source: string, paths: string[][]][];
   governsAccess: boolean;
   /** Whether a query reads the models of the files that this one imports. */
   needsImports: boolean;
   /** Of what it imports too. A notebook has none: search does not read it. */
   declaredTexts?: DeclaredTexts[];
   /** The compiler's own warnings. */
   problems: Model["problems"];
   annotationFindings: ReturnType<typeof modelAnnotationFindings>[number][];
   chartTagFindings: ChartTagFinding[];
   authorSql: AuthorSqlInventory;
   physicalTableReads: PhysicalTableRead[];
   /** Of a notebook, whose `model` is that of its last cell. */
   cells?: SavedCell[];
   /** Of a report. */
   report?: SavedReport;
   /**
    * What search reads, before it is known which sources a caller may query. A
    * connection's identity in its build IDs is the connection's name
    * (given_schemas.ts), so they match no table: only the plan of the stored
    * tables reads them.
    * Absent for a notebook, which search does not read.
    */
   entities?:
      | Omit<Planned, "durationMs" | "indexReachMs">
      | Extract<ModelEntitiesPlan, { status: "failed" }>;
}

type SavedCell =
   | { type: "markdown"; text: string }
   | (Omit<
        Extract<CompiledNotebookCell, { type: "code" }>,
        "modelDef" | "query"
     > & {
        /** The model after this cell's own declarations. */
        model: ModelDef;
        /** Its last `run:`. Absent: it only declares. */
        query?: Query;
     });

/** What of a report only a compile tells. */
export interface SavedReport {
   layout: "grid" | "linear";
   tiles: {
      /** The tile's query, as `normalizeTileExpression` writes it. */
      query: string;
      /** Absent: the tile does not compile, or is no query a caller may run. */
      givens?: CompiledTileGivens;
   }[];
}

/** A text that does not compile, or that a check of the model refuses. */
export interface SavedFailure {
   failed: {
      message: string;
      /** The status a caller gets: the text does not compile, or is refused. */
      status: 424 | 400;
      /** Each problem, with its place in the text. */
      problems?: LogMessage[];
   };
}

/** A model file, as it is compiled. */
interface CompiledFile {
   /** Its path in the package. */
   path: string;
   /** The file and the package's folder where they are compiled. */
   compiledAt: { file: string; folder: string };
   text: string;
   styles: DataStyles;
   /** The texts of the file and of all it imports, by each path the model names them by. */
   texts: ReadonlyMap<string, string>;
   connections: LookupConnection<InfoConnection>;
   /** Whether the package limits what can be queried. */
   queriesLimited: boolean;
   /** The compiler's warnings, where the materializer does not tell them. */
   problems?: Model["problems"];
}

/** A notebook, each cell compiled over those before it. One of prose alone is an empty model. */
export async function notebookOf(
   runtime: Runtime,
   importBaseURL: URL,
   path: string,
   text: string,
) {
   const { materializer, cells } = await compileNotebookCells(
      runtime,
      importBaseURL,
      parseMalloynb(text, path).statements,
      rethrowRanOut,
   );
   return { materializer: materializer ?? runtime.loadModel(""), cells };
}

/** Checks a compiled model and works out what is saved with it. Throws for a check that refuses it. */
export async function savedModelOf(
   materializer: ModelMaterializer,
   file: CompiledFile,
   cells?: readonly CompiledNotebookCell[],
): Promise<SavedModel> {
   const compiled = await materializer.getModel();
   const model = modelDefOfModel(compiled);
   // A save is made once and read by many loads, which count the gates.
   const checked = await extractCheckedModel(
      materializer,
      compiled,
      undefined,
      { recordMetrics: false, throwWhenRanOut: true },
   );
   const { sources, queries, givens, sourceInfos } = checked;
   const codeCells = (cells ?? []).filter((cell) => cell.type === "code");
   const report = cells
      ? undefined
      : await reportOf(materializer, file.path, model, checked);
   return {
      model,
      text: file.text,
      styles: file.styles,
      info: modelInfoOf(model),
      sources,
      queries,
      givens,
      sourceInfos,
      filters: [...checked.filterMap],
      gateWarnings: checked.warnings,
      gateUsage: [...checked.gateUsage],
      governsAccess: governsAccess(model),
      needsImports: needsImports([
         model,
         ...codeCells.flatMap(({ modelDef, query }) => [
            modelDef,
            query?.queryDef,
         ]),
      ]),
      problems: file.problems ?? compiled.problems,
      annotationFindings: cells
         ? [
              ...notebookAnnotationFindings(
                 model,
                 codeCells.map(({ modelDef }) => modelDef),
              ),
           ]
         : [...modelAnnotationFindings(model)],
      chartTagFindings: await chartTagFindings(materializer, checked),
      authorSql: authorSqlInventory(
         model,
         codeCells.map((cell) => [
            cell.modelDef.queryList,
            cell.query?.queryDef,
         ]),
         [model, ...codeCells.map(({ modelDef }) => modelDef)],
      ),
      physicalTableReads: physicalTableReads(model),
      ...(cells
         ? { cells: cells.map(savedCellOf) }
         : {
              entities: await entitiesOf(compiled, file),
              declaredTexts: declaredTextsOf(model, (url) =>
                 url.startsWith("file:")
                    ? file.texts.get(fileURLToPath(url))
                    : undefined,
              ),
           }),
      ...(report && { report }),
   };
}

function savedCellOf(cell: CompiledNotebookCell): SavedCell {
   if (cell.type === "markdown") return cell;
   const { modelDef: model, query, ...rest } = cell;
   return { ...rest, model, ...(query && { query: query.queryDef }) };
}

/** For what would otherwise be saved as if the text were at fault. */
function rethrowRanOut(error: unknown): void {
   if (error instanceof RangeError) throw error;
}

async function reportOf(
   materializer: ModelMaterializer,
   path: string,
   model: ModelDef,
   { givens, sources }: Pick<CheckedModel, "givens" | "sources">,
): Promise<SavedReport | undefined> {
   const facts = reportFactsOf(path, model, { givens, sources });
   let reading: ReportReading;
   try {
      reading = reportReadingOf(path, factsReportTag(facts), facts);
   } catch (error) {
      // Not served, as in a loaded package.
      rethrowRanOut(error);
      return undefined;
   }
   if (reading.status !== "served") return undefined;
   const queries = (reading.manifest?.tiles ?? []).flatMap((tile) =>
      tile.kind === "query" ? [tile.query] : [],
   );
   const compiled = await compileTileGivens(
      queries,
      // A tile runs restricted. So one that names a table or SQL of its own asks
      // for no schema, and what cannot be read refuses no file for its sake.
      { loadQuery: (text) => materializer.loadRestrictedQuery(text) },
      (source) => gateGivenSource(sources, source),
      undefined,
      undefined,
      (_tile, error) => rethrowRanOut(error),
   );
   const tiles = [...new Set(queries.map(normalizeTileExpression))].map(
      (query) => {
         const givens = compiled.get(query);
         return { query, ...(givens && { givens }) };
      },
   );
   return { layout: reading.layout, tiles };
}

/**
 * The failure to save for `error`. Throws `error` when the text is not at
 * fault: what a crash, a full disk or a full stack stopped is no fact about the
 * text.
 */
export async function savedFailureOf(
   error: unknown,
   {
      texts,
      textOf,
      connections,
   }: Pick<CompiledFile, "texts" | "connections"> & {
      /** The text of the package's file at a URL. */
      textOf(url: string): Promise<string | undefined>;
   },
): Promise<SavedFailure> {
   if (error instanceof RangeError) throw error;
   const told =
      error instanceof ImportOutsidePackageError
         ? importOutsidePackageProblem()
         : (translatorMalloyError(error) ??
           explainFewerColumns(
              await explainUnresolvedTables(
                 error,
                 (name) => connections.lookupConnection(name),
                 textOf,
              ),
              texts.values(),
           ));
   if (told instanceof MalloyError) {
      const { message, problems } = told;
      return { failed: { message, status: 424, problems } };
   }
   if (
      told instanceof ModelCompilationError ||
      told instanceof TagCopiesError
   ) {
      return { failed: { message: told.message, status: 424 } };
   }
   if (told instanceof BadRequestError) {
      return { failed: { message: told.message, status: 400 } };
   }
   throw error;
}

async function entitiesOf(
   compiled: Model,
   file: CompiledFile,
): Promise<SavedModel["entities"]> {
   const plan = await planModelFileEntities(
      {
         relativePath: file.path,
         absolutePath: file.compiledAt.file,
         model: compiled,
         text: file.text,
      },
      {
         packageRoot: file.compiledAt.folder,
         connections: file.connections,
         provisional: file.queriesLimited,
         texts: file.texts,
      },
   );
   const ranOut =
      plan.status === "failed"
         ? plan.ranOut
         : plan.fingerprintFailures.some(({ value }) => value.ranOut);
   if (ranOut) throw new RangeError("The facts for search could not be read.");
   if (plan.status === "failed") return plan;
   const { durationMs: _, indexReachMs: _reach, ...planned } = plan;
   return planned;
}

/** What the chart tag checker says of each query and view that carries a tag. */
async function chartTagFindings(
   materializer: ModelMaterializer,
   { queries, sources }: Pick<CheckedModel, "queries" | "sources">,
): Promise<ChartTagFinding[]> {
   const targets = renderTagTargets(queries, sources);
   if (targets.length === 0) return [];
   // Heavy, so loaded by the first model that has a tag. It leaves no DOM behind.
   const { validateRenderTags } = await import("@malloydata/render-validator");
   // Malloy shares it between queries only once it is there.
   void (await materializer.getModel()).queryModel;
   const findings: ChartTagFinding[] = [];
   for (const { label, queryString } of targets) {
      let result;
      try {
         const facts = await compileFacts(materializer.loadQuery(queryString));
         result = facts.stableResult();
      } catch (error) {
         if (error instanceof RangeError) throw error;
         // A query that does not compile is reported where it is run.
         continue;
      }
      assertResultTagCopies(result);
      const logs = filterPublisherOwnedRenderLogs(
         validateRenderTags(result as Parameters<typeof validateRenderTags>[0]),
         false,
      );
      for (const { message, severity } of logs) {
         findings.push({
            subject: label,
            message,
            severity: severity === "error" ? "error" : "warn",
         });
      }
   }
   return findings;
}
