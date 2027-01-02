// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import "../core/native_type_names";
import "../core/annotations/tag_copies";
import { notePositionKey } from "../core/annotations/annotations";
import { compileFacts } from "../model/compile_facts";
import { FileImports } from "../model/file_imports";
import { compiledSQL } from "../query/query_execution";
import type { CheckedRunnable } from "../governance/governed_runnable";
import {
   surfaceOf,
   type SurfaceRule,
   withSurface,
} from "../governance/surface_view";
import {
   assertRefinementWhere,
   assertTimezoneReads,
   shownSQL,
   type ExtractQueryTarget,
} from "../extracts/extract_query_checks";
import { refusalForCaller } from "../governance/discovery_lock";
import { noteOpenersIn } from "../extracts/extract_scan";
import {
   plansAnyTable as onePlanPlansAnyTable,
   readTargetContainers,
} from "../materialization";
import type {
   GivenValue,
   LogMessage,
   MalloyConfig,
   Model as MalloyModel,
   ModelDef,
} from "@malloydata/malloy";
import { MalloyError, Runtime } from "@malloydata/malloy";

import * as fs from "fs";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { recordAuthorizeGuardRejection } from "../governance/authorize_metrics";
import { parseMalloynb } from "../deprecated/malloynb";
import { compileNotebookCells } from "../model/model_notebook_cell";
import { NOTEBOOK_FILE_SUFFIX } from "../../constants";
import {
   AccessDeniedError,
   BadRequestError,
   BuildPlanRefreshingError,
   CompileRefusedError,
   isLoadRefusal,
   ModelCompilationError,
   NotQueryableError,
   PackageLoadTimeoutError,
   RenderTagRefusedError,
   UnparseableTextError,
} from "../../errors";
import { logger } from "../../logger";
import { getPackageLoadPool } from "../package/load/package_load_pool";
import { redactSecrets } from "../../redaction";
import { withheldFatalText } from "../../duckdb_fatal";
import { loadOutcomeOrThrow } from "../package/package_load_gates";
import {
   assertSafePackageName,
   assertSafeRelativeModelPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { lazyCounter } from "../../telemetry";
import {
   callerVisibleText,
   OUTSIDE_PACKAGE,
   packageRelativeText,
   withPackageRelativeErrors,
} from "../../package_relative_text";
import {
   packageRelativePath,
   packageURLReader,
   readPackageURL,
} from "../../utils";
import {
   ANNOTATION_GATE_NEAR_MISS_CODE,
   ANNOTATION_MALFORMED_ROUTE_CODE,
   annotationNearMisses,
   indexRuleFindings,
   authoredNotes,
   givenNotes,
   withRunFindings,
} from "../model/annotation_near_miss";
import {
   findingSeverity,
   routeOfNote,
} from "../core/annotations/annotation_reader";
import { readColumnNote } from "../core/annotations/column_note";
import { assertAnnotationsWithinLimits } from "./annotation_size";
import {
   assertNoCallerAuthorizeAnnotation,
   gateGrammarRefusalsInText,
   gateNearMissOf,
} from "../governance/authorize";
import type { CallerRegion } from "../governance/caller_joins";
import { compileDocument, type CompiledDocument } from "./compile_document";
import {
   assertNoRenderTags,
   assertNoRestrictedConstructs,
   exceedsDocumentBudget,
} from "./compile_restriction";
import { malloyGivensToApi, type MalloyGiven } from "../governance/given";
import { GivenBinder, isRuntimeGivenError } from "../governance/givens";
import { VersionRef } from "../core/identity";
import { Model, RENDER_TAG_CODE } from "../package/model";
import { extractCheckedModel } from "../model/model_load_checks";
import { ModelPolicy } from "../model/model_policy";
import { SchemaSource } from "../inputs/schema_source";
import {
   notebookLintProblems,
   reportedByDashboardLint,
} from "../reports/notebook_lint";
import {
   loadVerdictOfPlan,
   type MaterializationSummary,
   type PackageMaterialization,
} from "../materialization";

import { Package } from "../package/package";
import {
   carriesArtifactTag,
   isReportEligiblePath,
   notebookReaderProblem,
} from "../reports/report";
import { translatorMalloyError } from "../model/translator_error";
import {
   connectionsWaitedFor,
   ExtractRerootTextChangedError,
   extractBinderOf,
   type UncheckedExtract,
} from "../extracts/extract_binding";
import { formatProblem, lastRunStatementText } from "../core/query_text";
import { problemInText, problemsInText } from "../core/text_span";
import {
   refinementRefused,
   rerootViewCall,
   type ViewTarget,
} from "../extracts/extract_reroot_query";
import { explainUnresolvedTables } from "../model/unresolved_table_problem";
import {
   PARAMETER_DEFAULT_NOT_LITERAL_CODE,
   undescribableParameterDefaults,
} from "../model/model_info";
import { overlayKey } from "../core/overlay_key";
import { withModels } from "../package/load_package";
import { withPackageSandboxUse } from "../duckdb/package_sandbox_use";
import {
   overlayByUrl,
   overlaidText,
   type OverlayFile,
} from "./request_overlay";
import {
   compileURL,
   diskFile,
   valueInPackageFolder,
} from "../core/compile_root";

/**
 * The warning a `/compile` with `includeSql` carries when it withholds the
 * SQL: no model in the package to govern the query with (rule K-1), or an
 * input the query reads is refused or not checked yet.
 */
const COMPILE_SQL_WITHHELD_CODE = "compile-sql-withheld";

/**
 * Append-scope compile refusals, by reason.
 *
 * Labelled so a dependency outage is distinguishable from a caller sending
 * forbidden text. `restricted_construct` and `render_tag` (a URL-producing
 * render tag or markup in a label) are the caller's text;
 * `base_model_load_failed` is the named model failing to load.
 */
const getCompileRefusalsCounter = lazyCounter(
   "publisher_compile_refusals_total",
   "Compiles refused at append scope, labelled by reason and environment",
);

/**
 * What the submitted source means to /compile, and how far the check reaches.
 *
 * - "append" (the default): the source is appended to the target model and compiled in its namespace. Right for
 *   validating NEW definitions and queries; an edit to an existing definition
 *   collides ("Cannot redefine"), and diagnostics are positioned in the
 *   concatenated virtual file.
 * - "file": the source is compiled AS the target model file, replacing its
 *   on-disk content for this check. Right for validating an edit before
 *   saving; diagnostics land at true file coordinates.
 * - "package": a dry-run of every .malloy file in the package as saved —
 *   validation with reload's reach but none of its effects on the served
 *   model. An optional source replaces the target file's content, so
 *   importers compile against the edit ("what breaks if I save this?").
 */
const COMPILE_SCOPES = ["append", "file", "package"] as const;
export type CompileScope = (typeof COMPILE_SCOPES)[number];

/** A compiler diagnostic tagged with the package-relative model it belongs
 *  to, resolvable from `at.url` — load-bearing at scope "package", where
 *  problems from every file share one array. */
export type TaggedLogMessage = LogMessage & { model?: string };

/** The package-relative model path of a file inside the package, `/`-separated on every platform; undefined outside it. */
export function packageRelativeModelPath(
   packagePath: string,
   filePath: string,
   pathModule: Pick<typeof path, "relative" | "isAbsolute" | "sep"> = path,
): string | undefined {
   const rel = pathModule.relative(packagePath, filePath);
   if (rel === "" || rel.startsWith("..") || pathModule.isAbsolute(rel)) {
      return undefined;
   }
   return rel.split(pathModule.sep).join("/");
}

/**
 * Run a /compile authorize gate, converting an access denial on a
 * boundary-hidden target into the boundary's generic 404.
 *
 * /compile is exempt from the query boundary so a curated package stays
 * authorable, but must not become an existence oracle: a 403 naming a source
 * that is both boundary-hidden and `#(authorize)`-gated proves it exists, where
 * the query surface answers a flat 404. Re-running the boundary on the denial
 * path only keeps "hidden is indistinguishable from nonexistent"; a target the
 * boundary does not hide keeps its informative 403.
 */
async function denyHiddenAsNotQueryable<T>(
   convert: () => void | Promise<void>,
   gate: () => Promise<T>,
): Promise<T> {
   try {
      return await gate();
   } catch (error) {
      if (error instanceof AccessDeniedError) {
         // The conversion must resolve the target at least as well as the gate
         // that denied it: the pre-compile text gate converts on surface
         // syntax, but the compiled gate must convert on the COMPILED run
         // target, or a multi-statement decoy / derivation alias keeps a 403
         // that names the hidden source. Each call site passes the matching
         // boundary check.
         await convert();
      }
      throw error;
   }
}

/** What /compile needs from the Environment it runs in. */
export interface CompileSourceHost {
   environmentName: string;
   /** Where the unversioned package is read: its source directory when watched. */
   packageRoot(packageName: string): string;
   withPackageLock<T>(packageName: string, fn: () => Promise<T>): Promise<T>;
   /** Load (or return) the package; the caller already holds its lock. */
   loadPackageLocked(packageName: string): Promise<Package>;
   /**
    * The published version a compile runs in, loaded, or undefined for the
    * package's single unversioned slot. A malformed, unknown or archived
    * `versionId` throws (400, 404, 410). `underLock` is the re-check made
    * holding the package lock: a first versioned publish may have committed
    * while the compile waited, leaving `<pkg>/` holding versions.
    */
   versionedPackage(
      packageName: string,
      versionId: VersionRef,
      underLock: boolean,
   ): Promise<Package | undefined>;
}

/** What /compile answers, at every scope. */
export type CompileSourceResult = {
   problems: TaggedLogMessage[];
   sql?: string;
   document?: CompiledDocument;
   /** Scope `package`: each materialized item the dry run plans. */
   materializationSummary?: MaterializationSummary;
};

type ModelMaterializer = ReturnType<Runtime["loadModel"]>;
type QueryMaterializer = ReturnType<ModelMaterializer["loadFinalQuery"]>;

interface CompileRequest {
   packageName: string;
   modelName: string;
   source: string | undefined;
   includeSql: boolean;
   givens: Record<string, GivenValue> | undefined;
   scope: CompileScope;
   /**
    * Package files read instead of, or beside, the package's own for this
    * compile only (scopes "file" and "package"; see `request_overlay.ts`).
    */
   overlay?: readonly OverlayFile[];
}

/** The model that decides a compile's gates, and whether it is the file's own. */
interface PackageGateModel {
   model: Model | undefined;
   exact: boolean;
}

/**
 * Everything the three scopes share, opened once under the package lock: the
 * paths, the virtual file and its text, the package, the authorize gate model
 * and the runtime that compiles against it.
 */
interface CompileContext extends CompileRequest {
   environmentName: string;
   modelPath: string;
   packagePath: string;
   virtualUrl: URL;
   virtualUri: string;
   /** The text served for the virtual file. */
   fullSource: string;
   /** Where the caller's own text sits in the compiled file ("append" only). */
   callerRegion: CallerRegion | undefined;
   pkg: Package;
   /** The package's own model of the file; undefined when it has none. */
   served: Model | undefined;
   gateModel: Model | undefined;
   hasExactGateModel: boolean;
   boundManifestEntries: ReturnType<
      PackageMaterialization["binding"]["getBuildManifestEntries"]
   >;
   runtime: Runtime;
   /**
    * What append-scope text extends in a published version: the version's own
    * model. Its files never change, so nothing is compiled again. Undefined for
    * a package edited in place, whose files may be newer than what is loaded,
    * and for a file that did not compile.
    */
   versionModel: ModelDef | undefined;
   /** The text the compile reads at `url`, or undefined when it cannot. */
   readText: (url: string) => Promise<string | undefined>;
   /** Append-scope text that may be a document, gated cell by cell. */
   documentCandidate: boolean;
   runEarlyGate: () => Promise<void>;
   /** The surface append-scope text compiles against; undefined, the whole model. */
   surfaceRule: SurfaceRule | undefined;
   tagProblems: (problems: LogMessage[]) => TaggedLogMessage[];
   /**
    * The extracts' view targets this compile's text reaches, each at the
    * URL this compile names its file by (the virtual file, for the model's
    * own at "append").
    */
   viewTargets: ViewTarget[];
   /**
    * The extracts' targets as a query's checks read them, a named query
    * target's declaration at the URL this compile names its file by.
    */
   extractQueryTargets: ExtractQueryTarget[];
}

/**
 * Compile `source` against a package, as the compile route and tool do. Its
 * schema reads (a DESCRIBE on a schema-cache miss) are the package's upkeep,
 * never a query: they leave a package sandbox's `queried` mark alone
 * (package_sandbox_use.ts), as a load worker's compile does.
 */
export function compileSource(
   ...args: Parameters<typeof compileSourceWork>
): Promise<CompileSourceResult> {
   return withPackageSandboxUse({ upkeep: true }, () =>
      compileSourceWork(...args),
   );
}

async function compileSourceWork(
   host: CompileSourceHost,
   packageName: string,
   modelName: string,
   source: string | undefined,
   includeSql: boolean = false,
   givens?: Record<string, GivenValue>,
   scope: CompileScope = "append",
   versionId: VersionRef = VersionRef.LATEST,
   overlay?: readonly OverlayFile[],
): Promise<CompileSourceResult> {
   const request: CompileRequest = {
      packageName,
      modelName,
      source,
      includeSql,
      givens,
      scope,
      ...(overlay && overlay.length > 0 ? { overlay } : {}),
   };
   assertValidCompileRequest(request);
   // A refusal that lists the published sources lists only those the
   // caller's givens let discovery show, as on the query route.
   const compileIn = (versioned: Package | undefined) =>
      withWhatIfExtracts(host, request, versioned, async (unchecked) => {
         const result = await compileWith(versioned);
         // Text to append declares no extract, and is told of none.
         if (scope === "append" || !unchecked) return result;
         const warnings = unchecked().map(
            ({ modelPath, message }) =>
               ({
                  severity: "warn",
                  code: "extract-origin-unreachable",
                  message,
                  model: modelPath,
               }) as TaggedLogMessage,
         );
         return { ...result, problems: [...result.problems, ...warnings] };
      }).catch(async (error: unknown) => {
         throw await refusalForCaller(error, givens);
      });
   const compileWith = async (versioned: Package | undefined) => {
      // Locked variant: an unversioned compile already holds the package mutex.
      const pkg = versioned ?? (await host.loadPackageLocked(packageName));
      const gatePath = pkg.gateModelPath(modelName);
      // The whole compile reads this one model, so it runs inside. The text may
      // declare what the saved model does not, and its checks then ask for the
      // models of the files that it imports.
      return withModels(pkg, [gatePath], ([model]) =>
         compileOver(versioned, pkg, { model, exact: gatePath === modelName }),
      );
   };
   const compileOver = async (
      versioned: Package | undefined,
      pkg: Package,
      gate: PackageGateModel,
   ) => {
      const ctx = await openCompileContext(host, request, versioned, pkg, gate);
      // The diagnostics, and a refusal, name the package's files
      // package-relative, never where this server keeps them.
      const result = await withSurface(ctx.surfaceRule, () =>
         withPackageRelativeErrors(ctx.packagePath, () => {
            if (scope === "package") return compilePackageDryRun(ctx);
            if (scope === "file") return compileFile(ctx);
            return compileAppend(ctx);
         }),
      );
      return {
         ...result,
         problems: result.problems.map((problem) =>
            packageRelativeProblem(problem, ctx.packagePath),
         ),
      };
   };
   // A published version compiles in its own folder with no lock: its files
   // never change.
   const versioned = await host.versionedPackage(packageName, versionId, false);
   if (versioned) return compileIn(versioned);
   // An unversioned package compiles in its single slot, holding the
   // per-package mutex across every disk read (the model file and the imports
   // `runtime.loadModel` resolves), which excludes install's rename swap and
   // delete's rename-to-retired, so a compile never observes a half-rewritten
   // tree.
   return host.withPackageLock(packageName, async () =>
      compileIn(await host.versionedPackage(packageName, versionId, true)),
   );
}

/**
 * Run `fn` against the extract targets the request's text declares: a file
 * or package what-if replaces the model's text and adds its overlay, and its
 * readers bind to the targets that text declares, never the served models'
 * (extracts/extract_binding.ts). A package with no extract binder runs `fn`
 * as it is.
 */
async function withWhatIfExtracts<T>(
   host: CompileSourceHost,
   request: CompileRequest,
   versioned: Package | undefined,
   fn: (unchecked?: () => UncheckedExtract[]) => Promise<T>,
): Promise<T> {
   const pkg = versioned ?? (await host.loadPackageLocked(request.packageName));
   const binder = extractBinderOf(pkg.getMalloyConfig());
   if (!binder) return fn();
   const overlay = new Map<string, string>();
   for (const file of request.overlay ?? []) {
      overlay.set(file.path, file.content);
   }
   const replaced =
      request.source ??
      (request.scope === "file"
         ? overlaidText(request.overlay, request.modelName)
         : undefined);
   if (request.scope !== "append" && replaced !== undefined) {
      overlay.set(request.modelName, replaced);
   }
   return binder.withWhatIf(overlay, fn);
}

/**
 * `problem` as a caller may read it: its message naming the package's files
 * package-relative, and its `at.url` a package file's path relative to the
 * package root, decoded (`sub dir/a b.malloy`, not `sub%20dir/…`), or
 * {@link OUTSIDE_PACKAGE} for a file outside the package. A DuckDB INTERNAL
 * or FATAL error's text, which Malloy wraps in its own (`Invalid SQL, …`, a
 * schema read failure) and which can quote a value or a server path, is
 * fixed words, as a load records it (#2379).
 */
function packageRelativeProblem(
   problem: TaggedLogMessage,
   packagePath: string,
): TaggedLogMessage {
   const at = (problem as { at?: { url?: string } }).at;
   return {
      ...valueInPackageFolder(problem, packagePath),
      message: callerVisibleText(
         withheldFatalText(problem.message) ?? problem.message,
         packagePath,
      ),
      ...(at?.url !== undefined && {
         at: { ...at, url: callerVisibleUrl(at.url, packagePath) },
      }),
   } as TaggedLogMessage;
}

function callerVisibleUrl(url: string, packagePath: string): string {
   if (!url.toLowerCase().startsWith("file:")) {
      return callerVisibleText(url, packagePath);
   }
   const relative = packageRelativeText(url, packagePath);
   if (relative.toLowerCase().startsWith("file:")) return OUTSIDE_PACKAGE;
   try {
      return decodeURIComponent(relative);
   } catch {
      return relative;
   }
}

/** The argument checks every scope runs before taking the package lock. */
function assertValidCompileRequest({
   packageName,
   modelName,
   source,
   includeSql,
   scope,
   overlay,
}: CompileRequest): void {
   assertSafePackageName(packageName);
   assertSafeRelativeModelPath(modelName);
   // Before anything parses the caller's text, the authorize check below included.
   assertAnnotationsWithinLimits([
      ...(source !== undefined ? [source] : []),
      ...(overlay ?? []).map((file) => file.content),
   ]);
   if (!COMPILE_SCOPES.includes(scope)) {
      throw new BadRequestError(
         `Invalid compile scope "${String(scope)}": expected one of ` +
            `${COMPILE_SCOPES.map((s) => `"${s}"`).join(", ")}.`,
      );
   }
   // Scope decides what `source` means, so it decides whether one is
   // required: "append" and "file" compile the submitted text (nothing to
   // do without it), while "package" is a dry-run of the files as saved and
   // takes source only as an optional what-if replacement for modelPath.
   if (overlay !== undefined) {
      if (scope === "append") {
         throw new BadRequestError(
            `\`files\` is not available at scope "append", which checks text ` +
               `against the package as published. Fix: use scope "file" or ` +
               `"package".`,
         );
      }
      if (
         source !== undefined &&
         overlaidText(overlay, modelName) !== undefined
      ) {
         throw new BadRequestError(
            `"${modelName}" is given twice, as \`source\` and in \`files\`. ` +
               `Fix: send its text in one of them.`,
         );
      }
   }
   // At scope "file" the model's text may come from the overlay instead.
   const modelTextGiven =
      source !== undefined ||
      (scope === "file" && overlaidText(overlay, modelName) !== undefined);
   if (!modelTextGiven && scope !== "package") {
      throw new BadRequestError(
         `Compile scope "${scope}" requires a source to compile. ` +
            `Fix: pass the Malloy text in "source", or use scope "package" ` +
            `to validate the package's files as saved.`,
      );
   }
   if (scope === "package" && includeSql) {
      throw new BadRequestError(
         `includeSql is not available at scope "package": the dry-run has ` +
            `no single runnable query to extract SQL from. Fix: compile ` +
            `the runnable text at scope "append" or "file" instead.`,
      );
   }
   // The submitted source lands in the package's namespace, so an authorize
   // annotation in it would sit alongside — or displace — the author's. Same
   // rejection as the query path, on every scope.
   if (source !== undefined) {
      try {
         assertNoCallerAuthorizeAnnotation(source);
      } catch (err) {
         recordAuthorizeGuardRejection("compile_source");
         // The gate is not compiled here, but the load's grammar check reads
         // the note's text alone, so a gate the load would refuse is named in
         // the load's own words before the author saves it.
         const refusals = gateGrammarRefusalsInText(source);
         if (refusals.length > 0 && err instanceof BadRequestError) {
            throw new BadRequestError(
               `${refusals.join("\n")}\n\nThe load refuses this gate. ${err.message}`,
            );
         }
         throw err;
      }
   }
   // A notebook (.malloynb) is markdown + cells. Text appended to it extends
   // the model its cells compile to, the one /query runs it in; it has no
   // file text to replace.
   if (
      modelName.endsWith(NOTEBOOK_FILE_SUFFIX) &&
      (scope === "file" || (scope === "package" && source !== undefined))
   ) {
      throw new BadRequestError(
         `Cannot compile a notebook ("${modelName}") at scope "${scope}". ` +
            `Fix: use scope "append" to check text against the notebook's ` +
            `cells, or name a .malloy model to replace its text.`,
      );
   }
}

/**
 * Resolve the paths and the virtual file, load the package, settle the
 * authorize gate model, run the early text gate (unless the text may be a
 * document, which is gated per cell) and build the runtime. The caller holds
 * the package lock.
 */
async function openCompileContext(
   host: CompileSourceHost,
   request: CompileRequest,
   /** The published version compiled in; undefined for the unversioned slot. */
   versioned: Package | undefined,
   pkg: Package,
   gate: PackageGateModel,
): Promise<CompileContext> {
   const served = gate.exact ? gate.model : undefined;
   const { packageName, modelName, givens, scope, overlay } = request;
   // At scope "file" the model's text may be the overlay's.
   const source =
      request.source ??
      (scope === "file" ? overlaidText(overlay, modelName) : undefined);
   // Sanitized join: input segments are allowlisted above; the
   // resolve-and-contain check here is the secondary guard CodeQL's
   // path-injection sanitizer recognises.
   const packagePath = versioned
      ? versioned.getPackagePath()
      : host.packageRoot(packageName);
   const modelPath = safeJoinUnderRoot(packagePath, modelName);
   // "append": a virtual file beside the model (so relative imports resolve)
   // holding the model plus the source. "file" (and "package" with a
   // source): the virtual file IS modelPath, so importers compile against
   // the new text.
   const modelUrl = compileURL(modelName);
   const virtualUrl =
      scope === "append"
         ? new URL("__compile_check.malloy", modelUrl)
         : modelUrl;
   const virtualUri = virtualUrl.toString();

   // Every package file compiles as the package compiles it: an extract
   // target answered from its copy, never live (extracts/extract_binding.ts).
   const binder = extractBinderOf(pkg.getMalloyConfig());
   const asCompiled = async (url: URL, text: string): Promise<string> => {
      if (!binder || url.protocol !== "file:") return text;
      // As spelled, or through the package's realpath, which the reader
      // also accepts; a file outside, the reader refuses.
      const relative = packageRelativePath(packagePath, fileURLToPath(url));
      return relative === undefined
         ? text
         : binder.rerootedText(relative, text);
   };
   const { fullSource, callerRegion } =
      scope === "append"
         ? await appendToSavedModel(
              packagePath,
              modelName,
              source,
              virtualUri,
              (text) => asCompiled(modelUrl, text),
           )
         : {
              fullSource:
                 source === undefined
                    ? ""
                    : await asCompiled(virtualUrl, source),
              callerRegion: undefined,
           };

   // Serve the source for the virtual file, then the request's overlay, and
   // read everything else from disk; at "package" with no source, the virtual
   // file is not substituted.
   const substitute = scope !== "package" || source !== undefined;
   const overlaid = overlayByUrl(overlay);
   const diskReader = packageURLReader(packagePath);
   const interceptingReader = {
      readURL: async (url: URL) => {
         if (substitute && url.toString() === virtualUri) {
            return fullSource;
         }
         const held = overlaid.get(overlayKey(url));
         if (held !== undefined) return asCompiled(url, held);
         const read = await diskReader.readURL(url);
         return typeof read === "string" ? asCompiled(url, read) : read;
      },
   };

   const { gateModel, hasExactGateModel } = await resolveGateModel(
      pkg,
      gate,
      { ...request, source },
      modelPath,
      packagePath,
      overlaid,
   );
   // A document is gated cell by cell, so one restricted cell does not refuse
   // the cells the caller may read. Text over the document budget is not
   // parsed to find out: naming `artifact` at all makes it a candidate, and
   // the budget refuses it below.
   const documentCandidate =
      scope === "append" &&
      source !== undefined &&
      (exceedsDocumentBudget(source)
         ? source.includes("artifact")
         : carriesArtifactTag(source));
   // Append-scope text is the caller's, and compiles against the published
   // surface (surface_view.ts), as on the query route.
   const surfaceRule =
      scope === "append" && hasExactGateModel
         ? gateModel?.surfaceRule()
         : undefined;
   const runEarlyGate = (): Promise<void> =>
      withSurface(surfaceRule, () => earlyGate());
   const earlyGate = async (): Promise<void> => {
      if (gateModel && hasExactGateModel && source !== undefined) {
         // Only the authorize gate (the *who* axis) applies to /compile, not
         // the query boundary (the *what* axis): gating the authoring loop
         // would make a curated package un-authorable. The boundary is
         // discovery curation, not access control; the accepted trade is
         // that /compile can reveal a non-exported source's schema (and,
         // with includeSql, SQL). Confidential sources use `#(authorize)`,
         // which applies here in full.
         await denyHiddenAsNotQueryable(
            () => {
               gateModel.assertQueryBoundaryEarly(undefined, undefined, source);
            },
            () =>
               gateModel
                  .governance()
                  .oracle.beforeCompileText(source, givens ?? {}, {
                     // File and package scope compile a whole author file: a
                     // locked name that is not the run statement must not
                     // refuse it, and its joins are author joins.
                     wholeFile: scope !== "append",
                  }),
         );
      }
   };
   if (!documentCandidate) await runEarlyGate();

   // The package's MalloyConfig (borrowed; the package lifecycle releases it)
   // and its freshness-filtered build manifest, so compile sees the same
   // duckdb and the same persist routing as execution: otherwise includeSql
   // would show base-table SQL that diverges from what runs, or name a table
   // past its window that execution no longer reads. The package dry-run
   // keeps the bound entries, as the reload it mirrors does.
   const boundManifestEntries = pkg
      .materialization()
      .binding.getBuildManifestEntries();
   // As Malloy reads them: each also under its compiler key.
   const freshManifestEntries = pkg
      .materialization()
      .binding.getFreshCompilerManifest();
   const versionModel =
      scope === "append" ? versioned && served?.getModelDef() : undefined;
   const connections = versionModel
      ? schemasOfNoDatabase(pkg.getMalloyConfig())
      : connectionsWaitedFor(pkg.getMalloyConfig());
   const runtime = new Runtime({
      urlReader: interceptingReader,
      connections,
      ...(versionModel ? {} : { config: pkg.getMalloyConfig() }),
      cacheManager: new FileImports({ connections }),
      buildManifest: freshManifestEntries
         ? { entries: freshManifestEntries, strict: false }
         : undefined,
   });

   // Tag each diagnostic with the package-relative model `at.url` points at;
   // the append-mode virtual file reports as the model it extends.
   const tagProblems = (problems: LogMessage[]): TaggedLogMessage[] =>
      problems.map((problem) => {
         const url = (problem as { at?: { url?: string } }).at?.url;
         let model: string | undefined;
         if (url && url.startsWith("file:")) {
            try {
               model = packageRelativeModelPath(
                  packagePath,
                  diskFile(packagePath, url),
               );
            } catch {
               // Not a resolvable file URL — leave the tag off.
            }
         }
         if (scope === "append" && url === virtualUri) {
            model = modelName;
         }
         return model !== undefined ? { ...problem, model } : problem;
      });

   return {
      ...request,
      source,
      environmentName: host.environmentName,
      modelPath,
      packagePath,
      virtualUrl,
      virtualUri,
      fullSource,
      callerRegion,
      pkg,
      served,
      gateModel,
      hasExactGateModel,
      extractQueryTargets: binder?.queryTargets() ?? [],
      viewTargets: (binder?.viewTargets() ?? []).map((t) => {
         // Named by this compile's URL for the file that declares it.
         const url =
            scope === "append" && t.modelPath === modelName
               ? virtualUri
               : t.modelPath !== undefined
                 ? compileURL(t.modelPath).href
                 : t.viewAt.url;
         return {
            ...t,
            sourceAt: { ...t.sourceAt, url },
            viewAt: { ...t.viewAt, url },
         };
      }),
      boundManifestEntries,
      runtime,
      versionModel,
      readText: async (url: string) => {
         try {
            const raw = await interceptingReader.readURL(new URL(url));
            return typeof raw === "string" ? raw : raw.contents;
         } catch {
            return undefined;
         }
      },
      documentCandidate,
      runEarlyGate,
      surfaceRule,
      tagProblems,
   };
}

/**
 * The append-scope virtual file: the saved model with the caller's text
 * after it, and where that text starts. For a notebook it is the caller's
 * text alone: it extends the model the notebook's cells compile to
 * (`loadAppendBase`), so its lines are the caller's own.
 */
async function appendToSavedModel(
   packagePath: string,
   /** Package-relative. */
   modelPath: string,
   source: string | undefined,
   virtualUri: string,
   /** The saved model's text as the package compiles it (its extract targets re-rooted). */
   compiled: (text: string) => Promise<string> = async (text) => text,
): Promise<{ fullSource: string; callerRegion: CallerRegion }> {
   const notebook = modelPath.endsWith(NOTEBOOK_FILE_SUFFIX);
   let modelContent = "";
   try {
      // Confined: a saved model that links out of the package is not read.
      if (!notebook) {
         modelContent = await compiled(
            await readPackageURL(packagePath, compileURL(modelPath)),
         );
      }
   } catch {
      // Empty content; a missing model is refused by `loadAppendBase`.
   }
   // The caller's text, on the lines it would take after the saved model's,
   // so every problem sits where it would in the saved file with the text
   // appended; the text extends the saved model rather than repeating it.
   const fullSource = modelContent
      ? `${"\n".repeat(modelContent.split("\n").length)}${source}`
      : (source ?? "");
   // Checked again in context: a saved model ending in an open block note
   // re-lexes the caller's prose. Both checks are load-bearing.
   if (source !== undefined && modelContent) {
      try {
         assertNoCallerAuthorizeAnnotation(source, `${modelContent}\n`);
      } catch (err) {
         recordAuthorizeGuardRejection("compile_source");
         throw err;
      }
   }
   // Where the caller's own text starts in the compiled file, so its joins
   // are gated as the query path gates them. "file" and "package" have
   // none: the whole text is the author's file.
   const callerRegion: CallerRegion = {
      kind: "span",
      url: virtualUri,
      // 0-based: the appended text starts on the line after the model's.
      fromLine: modelContent ? modelContent.split("\n").length : 0,
      text: source ?? "",
      ...(modelContent ? { savedUrl: compileURL(modelPath).href } : {}),
   };
   return { fullSource, callerRegion };
}

/**
 * The model whose `given:` block and authorize annotations gate the
 * submitted text, and whether it is the target file's own namespace.
 */
async function resolveGateModel(
   pkg: Package,
   gate: PackageGateModel,
   { packageName, modelName, source }: CompileRequest,
   modelPath: string,
   packagePath: string,
   /** The request's overlay by `file://` URL; empty when it has none. */
   overlaid: ReadonlyMap<string, string>,
): Promise<{ gateModel: Model | undefined; hasExactGateModel: boolean }> {
   // An overlay is author content, gated as the package's own files are: the
   // gates are the overlaid namespace's, so the model is compiled against it.
   if (overlaid.size > 0 && source !== undefined) {
      const withTarget = new Map(overlaid);
      withTarget.set(overlayKey(compileURL(modelName)), source);
      return {
         gateModel: await Model.create(
            packageName,
            packagePath,
            modelName,
            pkg.getMalloyConfig(),
            {
               buildManifest: pkg
                  .materialization()
                  .binding.getBuildManifestEntries(),
               overlay: withTarget,
               // Built outside the Package to decide the text's gates; it
               // runs no query, and carries no Package curation.
               policy: ModelPolicy.standalone(),
            },
         ),
         hasExactGateModel: true,
      };
   }
   // /compile can act as a schema oracle (columns in compile errors) and,
   // with includeSql, leak SQL, so the locks the text names are decided
   // BEFORE compiling against the package's cached Model, as on the query
   // path. A new model path has no cached Model; the compiled backstop then
   // evaluates gates carried by the runnable's own ModelDef.
   const { model, exact } = gate;
   // A file on disk but not in the cached package (added since the last
   // reload) is compiled once as an ephemeral gate model, so its givens and
   // authorize annotations come from the right namespace.
   if (!exact && source !== undefined) {
      const diskTarget = await fs.promises
         .stat(modelPath)
         .catch(() => undefined);
      if (diskTarget?.isFile()) {
         return {
            gateModel: await Model.create(
               packageName,
               packagePath,
               modelName,
               pkg.getMalloyConfig(),
               {
                  buildManifest: pkg
                     .materialization()
                     .binding.getBuildManifestEntries(),
                  // Gates only, as for the overlay model above.
                  policy: ModelPolicy.standalone(),
               },
            ),
            hasExactGateModel: true,
         };
      }
   }
   return { gateModel: model, hasExactGateModel: exact };
}

/**
 * The authorize gate on a compiled runnable: the gate model's own namespace
 * when it is the target file's, otherwise the gates the runnable's ModelDef
 * carries. A denial on a target the boundary hides answers as not queryable.
 * Resolves to the runnable governance returned (check-only): the only one
 * `/compile`'s SQL is made from.
 */
function gateCompiledRunnable(
   ctx: CompileContext,
   gateModel: Model,
   runnable: QueryMaterializer,
   callerRegion?: CallerRegion,
): Promise<CheckedRunnable> {
   const { hasExactGateModel, source, givens } = ctx;
   return denyHiddenAsNotQueryable(
      () => {
         if (!hasExactGateModel) {
            throw new NotQueryableError("Query target is not queryable.");
         }
         return gateModel.assertCompiledTargetQueryable(runnable, source);
      },
      () =>
         hasExactGateModel
            ? gateModel
                 .governance()
                 .assertAuthorizedForRunnable(
                    runnable,
                    givens ?? {},
                    callerRegion,
                 )
            : // No region: this gate model is another file's
              // namespace, so its source names cannot place a join.
              gateModel
                 .governance()
                 .assertAuthorizedFromCompiledRunnable(runnable, givens ?? {}),
   );
}

/**
 * Scope "file": the source is compiled AS the target model file. The file
 * is the author's, so its data roots are not gated (see compileAppend).
 */
async function compileFile(ctx: CompileContext): Promise<CompileSourceResult> {
   const result = await compileVirtualFile(ctx);
   if (result.problems.some((p) => p.severity === "error")) return result;
   if (!declaresMaterialization(ctx)) return result;
   // What the load would refuse or warn of the package with this file in
   // it: the same plan a reload derives, so a draft the load refuses never
   // compiles clean. Its near misses are the file's own scan's (above).
   let outcome: Awaited<ReturnType<typeof loadPackageInWorker>>;
   try {
      outcome = await loadPackageInWorker(ctx);
   } catch (error) {
      // The file compiled on its own, but the checks did not run (a worker
      // outage, or another file the package cannot load): say so rather
      // than answer clean. The package scope reports another file's problem.
      return {
         ...result,
         problems: [
            ...result.problems,
            ...ctx.tagProblems([
               materializationCheckSkipped(
                  // A refusal, or the worker's budget running out, says
                  // which (and the setting that bounds it), not a compile
                  // failure.
                  isLoadRefusal(error) ||
                     error instanceof PackageLoadTimeoutError
                     ? error.message
                     : "the package did not compile with this file in it",
               ),
            ]),
         ],
      };
   }
   const { collect, problems } = problemCollector(ctx.tagProblems);
   collect(result.problems);
   collect(
      loadVerdictProblems(ctx, outcome, {
         withNearMiss: false,
         compileErrorsReported: false,
      }),
   );
   return { ...result, problems };
}

/**
 * The routes that declare a stored table or an extract: any `#@` note (the
 * `persist` directive, or a deletion of it), and the bracketed routes in
 * every spelling Malloy routes.
 */
const MATERIALIZATION_ROUTES: ReadonlySet<string> = new Set([
   "@",
   "materialize",
   "rollup",
   "extract",
]);

/**
 * Whether the file-scope compile runs the load's materialization checks: a
 * note in the file is on a materialization route, as Malloy routes it, or
 * the package already plans a table (which another file may declare over
 * this one's sources). Text that does not parse runs them.
 */
function declaresMaterialization(ctx: CompileContext): boolean {
   if (plansAnyTable(ctx.pkg)) return true;
   const notes = noteOpenersIn(ctx.fullSource);
   return (
      notes === undefined ||
      notes.some((text) => MATERIALIZATION_ROUTES.has(routeOfNote(text) ?? ""))
   );
}

/**
 * Whether `pkg`'s one build plan plans any table, a stored entry or an
 * extract; true while its extracts are still being planned, and where they
 * could not be planned, so the checks run rather than be skipped on a plan
 * not yet known.
 */
function plansAnyTable(pkg: Package): boolean {
   try {
      return onePlanPlansAnyTable(pkg.getBuildPlan());
   } catch (error) {
      if (error instanceof BuildPlanRefreshingError) return true;
      throw error;
   }
}

/** The warning that the load's materialization checks did not run. */
function materializationCheckSkipped(reason: string): LogMessage {
   return {
      severity: "warn",
      message:
         "The materialization checks a load runs did not run, so their " +
         `findings are unknown rather than clean (${reason}). Compile at ` +
         'scope "package" or reload the package to see them.',
   } as LogMessage;
}

/**
 * The load's verdict on the package's materialization annotations, read off
 * the plan the dry-run's worker derived: each line the load fails with as an
 * error, each valid annotation the load leaves unbuilt as a warning.
 * `withNearMiss: false` leaves out the near misses a file's own scan reports.
 */
function loadVerdictProblems(
   ctx: CompileContext,
   outcome: Awaited<ReturnType<typeof loadPackageInWorker>>,
   {
      withNearMiss,
      compileErrorsReported,
   }: {
      withNearMiss: boolean;
      /** Whether the result carries every model's compile errors (package scope). */
      compileErrorsReported: boolean;
   },
): LogMessage[] {
   const workerPlan = outcome.buildPlan;
   if (!workerPlan) {
      // The worker left the plan for the main thread, which a compile skips,
      // or a model did not compile: at package scope that model's errors are
      // reported; at file scope another file's are not, so the skip is said.
      if (!outcome.models.some((m) => m.compilationError)) {
         return [materializationCheckSkipped("the compile ran out of time")];
      }
      return compileErrorsReported
         ? []
         : [
              materializationCheckSkipped(
                 "another file of the package does not compile",
              ),
           ];
   }
   if (!workerPlan.ok) return [materializationCheckSkipped(workerPlan.error)];
   const plan = workerPlan.packagePlan;
   const { refusals, warnings } = loadVerdictOfPlan(
      withNearMiss
         ? plan
         : {
              ...plan,
              modelGateLines: { ...plan.modelGateLines, nearMiss: [] },
           },
      {
         versionScoped:
            ctx.pkg.getPackageMetadata().scope === "version" &&
            ctx.pkg.getVersionId() !== undefined,
         // The manifest the worker read and planned with, which a package
         // compile may hold edited since the served package loaded.
         materialization: outcome.packageMetadata.materialization ?? null,
         // The `#(index)` dimensions of the models the worker compiled,
         // which it walked as the load walks its models.
         indexes: outcome.indexFreshness ?? [],
      },
   );
   return [
      ...refusals.map((line) => {
         const model = /^([^\s:]+\.malloy): /.exec(line)?.[1];
         const code = / \[([a-z0-9-]+)\]$/.exec(line)?.[1];
         return {
            severity: "error",
            message: line,
            ...(code ? { code } : {}),
            ...(model ? { model } : {}),
         } as LogMessage;
      }),
      ...warnings.map((w) => ({
         ...warningAsProblem(w, w.code),
         ...(w.model ? { model: w.model } : {}),
      })),
   ];
}

/**
 * Scope "append": the source is a fragment compiled in the target model's
 * namespace, contained to the surface the author published, and read as a
 * document when it carries an artifact tag.
 */
async function compileAppend(
   ctx: CompileContext,
): Promise<CompileSourceResult> {
   const { source, documentCandidate } = ctx;
   // Containment: an append FRAGMENT has no legitimate need for its own data
   // roots, and Malloy resolves schemas at compile time, so an unrestricted
   // one reaches the connection, filesystem and network without running a
   // query. "file" and "package" are NOT gated: there the source IS the model
   // file, and `import`/`connection.table(...)` are how a model declares what
   // it reads.
   const { appendBase: savedBase, baseModel: savedModel } =
      await loadAppendBase(ctx);
   // The caller's text extends the saved model as the query route's does:
   // through its published surface, where a name off it names nothing. The
   // fragment is judged against the same surface it compiles on, so a name
   // the surface frees is not a declaration the judge skips.
   const appendBase = await surfaceOf(savedBase, ctx.surfaceRule);
   const baseModel =
      appendBase === savedBase ? savedModel : await appendBase.getModel();
   // The fragment ALONE, against the compiled base model: passing the
   // concatenation would yield `Cannot redefine` for every source and abort
   // before the fragment is classified — a bypass. A continuation fragment
   // is a syntax error alone, which the gate refuses rather than approving.
   // A document's whole-text gate runs after the per-cell access phase.
   if (!documentCandidate) {
      await refuseConstructs(ctx, baseModel, source ?? "", false);
   }

   if (documentCandidate && source !== undefined) {
      const result = await compileAppendDocument(
         ctx,
         appendBase,
         baseModel,
         source,
      );
      if (result) return result;
      // Not a readable document after all, so the ordinary compile runs and the whole text is judged as one.
      await refuseConstructs(ctx, baseModel, source, false);
      await ctx.runEarlyGate();
   }

   // The virtual file holds only the caller's text, so it extends the
   // saved model rather than loading as a model of its own.
   return compileVirtualFile(ctx, appendBase);
}

/**
 * The connections of `config` for text that extends a compiled model and may
 * not read a table: a schema it asks for is an error, and nothing runs SQL.
 */
function schemasOfNoDatabase(
   config: MalloyConfig,
): SchemaSource["connections"] {
   return new SchemaSource(
      (name) => config.connections.lookupConnection(name),
      () => ({ table: () => undefined, sql: () => undefined }),
      "error",
   ).connections;
}

/**
 * The model the append-scope fragment is judged against, loaded once for
 * the gate and for a document.
 */
async function loadAppendBase(
   ctx: CompileContext,
): Promise<{ appendBase: ModelMaterializer; baseModel: MalloyModel }> {
   const { runtime, modelPath, modelName, environmentName, versionModel } = ctx;
   if (versionModel) {
      const appendBase = runtime._loadModelFromModelDef(versionModel);
      return { appendBase, baseModel: await appendBase.getModel() };
   }
   // The model as saved, WITHOUT the caller's text, so the caller cannot
   // widen the namespace it is judged against.
   //
   // `name!type(...)` and the `sql_*` family are classified only inside a
   // resolved FieldSpace; with no base model `run: base_source -> {…}` never
   // resolves and the construct is never classified. So a base model that
   // will not load fails the request rather than lowering the gate.
   try {
      const appendBase = modelName.endsWith(NOTEBOOK_FILE_SUFFIX)
         ? await loadNotebookBase(ctx)
         : runtime.loadModel(compileURL(modelName));
      const baseModel = await appendBase.getModel();
      return { appendBase, baseModel };
   } catch (thrown) {
      // The saved file is not the text its extracts were bound from: the
      // caller can act on that (reload), so it keeps its own 424 and message,
      // which names the file package-relative.
      if (thrown instanceof ExtractRerootTextChangedError) throw thrown;
      const error = await explainUnresolvedTables(
         thrown,
         (name) => runtime.connections.lookupConnection(name),
         ctx.readText,
      );
      // The detail stays server-side: returning the absolute `modelPath`
      // would answer "does this file exist and is it readable" for any path
      // a caller names. `warn`, not `error`: a caller typo reaches here, and
      // an unauthenticated 400 must not emit ERROR at a caller-chosen rate.
      logger.warn("Compile gate could not load the base model", {
         modelPath,
         error,
      });
      getCompileRefusalsCounter().add(1, {
         environment: environmentName,
         reason: "base_model_load_failed",
      });
      if (error instanceof MalloyError) {
         // One 400 for every MalloyError, as at `file`/`package` scope. Do
         // not split out a 503 on `failed-to-fetch-table-schema`: a missing
         // table produces that code too, and a down warehouse can surface as
         // `invalid-sql-source`. Malloy has no code meaning "unreachable".
         throw new CompileRefusedError(
            `Cannot validate the submitted source: the model ` +
               `"${modelName}" does not compile, so there is nothing ` +
               `to check the submitted source against. Problems: ` +
               // A DuckDB INTERNAL or FATAL error's text is fixed words here
               // too, as in every scope's diagnostics (#2379).
               error.problems
                  .map((p) => withheldFatalText(p.message) ?? p.message)
                  .join("; "),
         );
      }
      if (error instanceof ModelCompilationError) {
         // A notebook's own refusal, such as a cell whose sql() embeds a
         // gated source. /query on the same notebook answers with this
         // message, redacted the same way, so it is safe to show here.
         throw new CompileRefusedError(
            `Cannot validate the submitted source: the model ` +
               `"${modelName}" does not compile, so there is nothing ` +
               `to check the submitted source against. ` +
               redactSecrets(error.message),
         );
      }
      // Missing file, permission, anything else: the caller named a
      // model this server cannot load, which is theirs to correct.
      throw new CompileRefusedError(
         `Cannot validate the submitted source: the model ` +
            `"${modelName}" could not be loaded to check it against.`,
      );
   }
}

/**
 * The model a notebook's cells compile to, built as /query builds it: each
 * Malloy cell extends the one before (`compileNotebookCells`). A notebook
 * with no Malloy cells is an empty model.
 */
async function loadNotebookBase(
   ctx: CompileContext,
): Promise<ModelMaterializer> {
   const { runtime, modelName } = ctx;
   const modelUrl = compileURL(modelName);
   // Through the compile's reader: confined to the package, overlay first.
   const text = await ctx.readText(modelUrl.toString());
   if (text === undefined) {
      throw new Error(`Could not read notebook ${modelName}`);
   }
   const importBaseURL = new URL(".", modelUrl);
   const { materializer } = await compileNotebookCells(
      runtime,
      importBaseURL,
      parseMalloynb(text, modelName).statements,
   );
   return materializer ?? runtime.loadModel("", { importBaseURL });
}

// Only a refusal is counted; anything else the gate rethrows is an infrastructure failure.
function countRefusal(environmentName: string, error: unknown): void {
   // An unparseable tile is a compile problem for the document, not a refusal.
   if (
      error instanceof CompileRefusedError &&
      !(error instanceof UnparseableTextError)
   ) {
      getCompileRefusalsCounter().add(1, {
         environment: environmentName,
         reason:
            error instanceof RenderTagRefusedError
               ? "render_tag"
               : "restricted_construct",
      });
   }
}

async function refuseConstructs(
   ctx: CompileContext,
   baseModel: MalloyModel,
   text: string,
   renderTags: boolean,
): Promise<void> {
   try {
      await assertNoRestrictedConstructs(ctx.runtime, baseModel, text, {
         renderTags,
      });
   } catch (error) {
      countRefusal(ctx.environmentName, error);
      throw error;
   }
}

function refuseRenderTags(ctx: CompileContext, text: string): void {
   try {
      assertNoRenderTags(text);
   } catch (error) {
      countRefusal(ctx.environmentName, error);
      throw error;
   }
}

/**
 * Compile append-scope text as a document, gating each cell and tile.
 * Undefined when the text is not a readable document after all.
 */
async function compileAppendDocument(
   ctx: CompileContext,
   base: ModelMaterializer,
   baseModel: MalloyModel,
   source: string,
): Promise<CompileSourceResult | undefined> {
   const { gateModel: gate, hasExactGateModel: exact, givens } = ctx;
   // Syntactic and cheap, so it runs ahead of the cell reader; the compile-based gate runs once access is settled.
   refuseRenderTags(ctx, source);
   const result = await compileDocument({
      base,
      source,
      modelName: ctx.modelName,
      gates: {
         text: (text, definitions) =>
            gate && exact
               ? denyHiddenAsNotQueryable(
                    () => {
                       gate.assertQueryBoundaryEarly(
                          undefined,
                          undefined,
                          text,
                          definitions || undefined,
                       );
                    },
                    () =>
                       gate
                          .governance()
                          .oracle.beforeCompileText(text, givens ?? {}),
                 )
               : Promise.resolve(),
         compiled: (runnable) =>
            gate
               ? denyHiddenAsNotQueryable(
                    () => gate.assertCompiledTargetQueryable(runnable),
                    () =>
                       exact
                          ? gate
                               .governance()
                               .assertAuthorizedForRunnable(
                                  runnable,
                                  givens ?? {},
                               )
                          : gate
                               .governance()
                               .assertAuthorizedFromCompiledRunnable(
                                  runnable,
                                  givens ?? {},
                               ),
                 ).then(() => undefined)
               : Promise.resolve(),
         constructs: (text) => refuseConstructs(ctx, baseModel, text, true),
         document: (text) => refuseConstructs(ctx, baseModel, text, false),
         nameVisible: (query, definitions) => {
            gate?.governance().assertTextNameVisible(query, definitions);
         },
         boundaryCompiled: async (
            runnable,
            compiledSource,
            query,
            definitions,
         ) => {
            gate?.assertQueryBoundaryCompiled(
               compiledSource,
               query,
               definitions,
            );
            await gate
               ?.governance()
               .assertHiddenBasesReadOnlyThroughAuthoredStages(runnable);
            await gate
               ?.governance()
               .assertDocumentJoinsQueryable(
                  `${definitions}\n${query}`,
                  runnable,
               );
         },
         boundary: async (query, definitions) => {
            gate?.assertQueryBoundaryEarly(
               undefined,
               undefined,
               query,
               definitions,
            );
            await gate
               ?.governance()
               .assertDocumentJoinsQueryable(`${definitions}\n${query}`);
         },
      },
   });
   if (!result) return undefined;
   return {
      problems: result.problems.map((problem) => ({
         ...problem,
      })) as TaggedLogMessage[],
      ...(result.document && { document: result.document }),
   };
}

/**
 * Compile the virtual file ("append" and "file" scope): the compiled
 * authorize backstop, the optional SQL, and the diagnostics.
 */
/**
 * The compile's final query as the query route would run it, when it calls
 * an extract's view target: its last `run:` re-rooted on the target's
 * stored copy. Throws the query route's refusal for any other use of a view
 * target, or a generated name. Undefined when it reaches none.
 */
function viewCallAsServed(
   ctx: CompileContext,
   modelMaterializer: ModelMaterializer,
   modelDef: ModelDef,
):
   | {
        materializer: QueryMaterializer;
        target: ViewTarget;
        refined: boolean;
        /** A compile failure of the re-rooted query as the query route words it. */
        refusal: (error: MalloyError) => Error;
     }
   | undefined {
   // The caller's own text: at "append" all of it, as the query route reads
   // an ad-hoc query; otherwise the file's last `run:`, since the rest of
   // the file is the model that declares the view.
   const text =
      ctx.source === undefined
         ? undefined
         : ctx.scope === "append"
           ? ctx.source
           : lastRunStatementText(ctx.source);
   if (text === undefined) return undefined;
   // At "append" the caller's text is an ad-hoc query on the served
   // model, so the served model decides, exactly as the query route does.
   const appendedTo = ctx.scope === "append" ? ctx.served : undefined;
   const served = appendedTo?.getModelDef() ? appendedTo : undefined;
   const rerooted = served
      ? served.rerootExtractViewCall({ query: text })
      : rerootViewCall(
           { query: text },
           modelDef.contents as Parameters<typeof rerootViewCall>[1],
           ctx.viewTargets,
        );
   const run =
      rerooted?.request.query !== undefined
         ? lastRunStatementText(rerooted.request.query)
         : undefined;
   if (!rerooted || run === undefined) return undefined;
   const full = rerooted.request.query!;
   const at = full.lastIndexOf(run);
   const before = full.slice(0, Math.max(0, at));
   const lineShift = before.split("\n").length - 1;
   const columnShift = before.length - (before.lastIndexOf("\n") + 1);
   return {
      materializer: modelMaterializer.loadQuery(run),
      target: rerooted.target,
      refined: rerooted.refined,
      // Located as the query route locates it, in the caller's re-rooted
      // text: this compiles only its last `run:`.
      refusal: (error) => {
         const errors = error.problems.filter((p) => p.severity === "error");
         if (errors.length === 0) {
            return refinementRefused(rerooted.target, error);
         }
         const message = errors
            .map(problemInText(run))
            .map((p) => {
               const start = p.at?.range?.start;
               if (!start) return formatProblem(p);
               return formatProblem({
                  ...p,
                  at: {
                     ...p.at!,
                     range: {
                        ...p.at!.range,
                        start: {
                           line: start.line + lineShift,
                           character:
                              start.line === 0
                                 ? start.character + columnShift
                                 : start.character,
                        },
                     },
                  },
               });
            })
            .join("; ");
         return refinementRefused(rerooted.target, new Error(message));
      },
   };
}

/**
 * Refuse `queryMaterializer`'s query, compiled, as the query route refuses
 * a query an extract's copy would answer differently from live
 * (extracts/extract_query_checks.ts): a refinement's where: on an output
 * that is not a plain projection, and a timezone: query over a stored
 * truncation. Nothing for a query that does not compile, which reports
 * why where its compile is read.
 */
async function assertExtractReads(
   ctx: CompileContext,
   queryMaterializer: QueryMaterializer | undefined,
): Promise<void> {
   if (!queryMaterializer || ctx.extractQueryTargets.length === 0) return;
   let compiled: { _query?: unknown; _modelDef?: ModelDef };
   try {
      compiled = (await queryMaterializer.getPreparedQuery()) as {
         _query?: unknown;
         _modelDef?: ModelDef;
      };
   } catch {
      return;
   }
   assertRefinementWhere(
      compiled._query,
      compiled._modelDef,
      ctx.extractQueryTargets,
   );
   assertTimezoneReads(
      compiled._query,
      compiled._modelDef,
      ctx.extractQueryTargets,
   );
}

/**
 * The compiled text's refined call of a view target (the caller's whole
 * text at scope "append", the file's last `run:` otherwise) judged as the
 * query route judges it: re-rooted on its copy and compiled over the model
 * as served, refused with EXTRACT_REFINEMENT_REFUSED when it does not
 * compile there or breaks the where: rule. Nothing for text that calls no
 * view target. Its live compile, which fails on a refinement only the copy
 * can take, is never the answer.
 */
async function assertViewCallAsServed(ctx: CompileContext): Promise<void> {
   if (ctx.source === undefined) return;
   const text =
      ctx.scope === "append" ? ctx.source : lastRunStatementText(ctx.source);
   if (text === undefined) return;
   const { served } = ctx;
   if (!served?.getModelDef()) return;
   const rerooted = served.rerootExtractViewCall({ query: text });
   const run =
      rerooted?.request.query !== undefined
         ? lastRunStatementText(rerooted.request.query)
         : undefined;
   const query = run === undefined ? undefined : served.loadServedQuery(run);
   if (!rerooted || !query) return;
   try {
      await query.getPreparedQuery();
   } catch (error) {
      if (error instanceof MalloyError) {
         throw refinementRefused(rerooted.target, error);
      }
      throw error;
   }
   await assertExtractReads(ctx, query);
}

/**
 * Whether the compiled text's final `run:` is one the caller wrote. At
 * "append" the compiled file is the saved model (or a notebook's cells)
 * followed by the caller's text, so the final query is theirs exactly when
 * their own text has a `run:`. That is decided from their text, not from
 * the compiled query's location: Malloy places a reference to a saved query
 * (`run: saved_q`, `run: saved_q + { limit: 1 }`) at the saved definition,
 * and a notebook's extended model does not list the cells' queries. With no
 * region ("file", "package"), the whole text is theirs.
 */
function finalQueryIsCallers(
   queryList: readonly unknown[] | undefined,
   region: CallerRegion | undefined,
): boolean {
   if (region?.kind === "span") {
      return lastRunStatementText(region.text) !== undefined;
   }
   return (queryList?.length ?? 0) > 0;
}

/**
 * The SQL serving runs for append-scope text a stored table answers, routed
 * by the served model as the query route routes it (`Model.routedSql`), or
 * undefined when it answers live, so the compile's own SQL stands. An answer
 * whose SQL cannot be shown has no `sql`, and live is not shown for it. The
 * compile's runtime substitutes only what Malloy's build manifest names,
 * never a table the served copy reads. Only at "append", where the caller's
 * text is an ad-hoc query on the served model; a whole file is not the
 * model serving runs, and an extract's re-rooted view call already reads
 * its stored copy.
 */
async function servedSql(
   ctx: CompileContext,
   rerootedViewCall: boolean,
): Promise<{ sql: string | undefined } | undefined> {
   if (ctx.scope !== "append" || rerootedViewCall) return undefined;
   if (ctx.source === undefined || !plansAnyTable(ctx.pkg)) return undefined;
   const { source, served } = ctx;
   if (!served?.getModelDef()) return undefined;
   try {
      return await served.routedSql(source, ctx.givens);
   } catch (error) {
      // A bad given is the caller's error, as in the compile's own SQL.
      if (isRuntimeGivenError(error)) throw error;
      // Only a preview: one the served model cannot route keeps the
      // compile's own SQL rather than failing a compile that succeeded.
      logger.debug("compile.served_sql.fell_back_to_live", {
         modelPath: ctx.modelName,
         error: error instanceof Error ? error.message : String(error),
      });
      return undefined;
   }
}

async function compileVirtualFile(
   ctx: CompileContext,
   /** A notebook's model: the virtual file extends it rather than loading alone. */
   base?: ModelMaterializer,
): Promise<CompileSourceResult> {
   const {
      runtime,
      virtualUrl,
      virtualUri,
      gateModel,
      includeSql,
      givens,
      modelName,
      fullSource,
      scope,
      tagProblems,
   } = ctx;
   try {
      const modelMaterializer = base
         ? base.extendModel(virtualUrl)
         : runtime.loadModel(virtualUrl);
      const model = await modelMaterializer.getModel();
      // MALLOY-GAP: the checks below read the compiled IR, which Model does not expose.
      const modelDef = model._modelDef;

      // Resolve the final query's materializer once (if there is one).
      let queryMaterializer: QueryMaterializer | null = null;
      try {
         queryMaterializer = modelMaterializer.loadFinalQuery();
      } catch {
         // No runnable query: nothing to gate or extract, and with no
         // runnable there is no result and no SQL to expose.
      }

      // Compiled authorize backstop, REGARDLESS of includeSql: compiling a
      // gated source is a schema oracle even without SQL. It gates what the
      // COMPILED final query reads, closing named-query and derivation
      // indirection the early text gate cannot see. (No boundary backstop:
      // /compile is exempt by design.) Unguarded, so a target gated solely
      // by what it derives from is never skipped. (A `source: x is gated`
      // alias carries the gate: only its OWN `#(authorize)` replaces it, and
      // caller text may not declare one.)
      let governed: CheckedRunnable | undefined;
      if (queryMaterializer && gateModel) {
         governed = await gateCompiledRunnable(
            ctx,
            gateModel,
            queryMaterializer,
            ctx.callerRegion,
         );
      }

      let sql: string | undefined;
      // The query as the query route would run it, with or without SQL: a
      // call of an extract's view target re-rooted on its stored copy, and
      // any use of one the query route refuses refused alike, in its words.
      const rerooted = queryMaterializer
         ? viewCallAsServed(ctx, modelMaterializer, modelDef)
         : undefined;
      if (rerooted) {
         queryMaterializer = rerooted.materializer;
         // The SQL is the re-rooted query's, so that is what is governed
         // for it, as the query route governs the re-rooted call.
         if (includeSql && gateModel) {
            governed = await gateCompiledRunnable(
               ctx,
               gateModel,
               queryMaterializer,
               ctx.callerRegion,
            );
         }
         // A refinement the copy cannot answer is refused without SQL too.
         if (!includeSql && rerooted.refined) {
            try {
               await rerooted.materializer.getPreparedQuery();
            } catch (error) {
               if (error instanceof MalloyError) {
                  throw rerooted.refusal(error);
               }
               throw error;
            }
         }
      }
      // A query the copy would answer differently from live is refused as
      // the query route refuses it, at every scope: a file's own view call,
      // which only a query re-roots, judged as the query route runs it.
      await assertExtractReads(ctx, queryMaterializer ?? undefined);
      if (scope !== "append") await assertViewCallAsServed(ctx);
      // A given value the compiled text's own filter types cannot read is
      // a 400, as on the query route, whether or not the text runs anything;
      // checked against the submitted text's givens, since this is the only
      // place /compile binds values.
      if (includeSql && givens) {
         GivenBinder.of(
            malloyGivensToApi(model.givens.values() as Iterable<MalloyGiven>),
         ).assertBound(givens);
      }
      // `loadFinalQuery()` is lazy, so a model with no `run:` still yields a
      // materializer, and its getSQL fails as a Malloy "compiler-bug"
      // ("Model has no queries"). Text that only declares, such as the
      // `query: q is src -> { … }` the tool description advises for a view
      // body, compiles clean and has no SQL to show. At "append" the final
      // query must also be the caller's: a saved model's own `run:` is not
      // SQL they asked for.
      const hasRunnable = finalQueryIsCallers(
         modelDef.queryList,
         ctx.callerRegion,
      );
      // Policy over data (K-1): SQL only from the runnable governance
      // returned. With no gate model (a package that serves no model yet)
      // there is nothing to govern with, so the SQL is withheld, and said so.
      const sqlWithheld: LogMessage[] =
         includeSql && queryMaterializer && hasRunnable && !governed
            ? ([
                 {
                    severity: "warn",
                    code: COMPILE_SQL_WITHHELD_CODE,
                    message:
                       "sql is withheld: the package serves no model yet, so there is no model to decide this query's gates with. Publish or reload a model in the package, then compile again.",
                 },
              ] as LogMessage[])
            : [];
      if (includeSql && hasRunnable && (governed || queryMaterializer)) {
         try {
            if (governed) {
               // Compiled first, so a bad given is refused as before.
               const live = await compiledSQL(governed, { givens }, (of) =>
                  shownSQL(of, ctx.extractQueryTargets),
               );
               const served = await servedSql(ctx, rerooted !== undefined);
               const refusal =
                  served === undefined && gateModel && queryMaterializer
                     ? await gateModel.liveSqlRefusal(
                          queryMaterializer,
                          ctx.source,
                       )
                     : undefined;
               // Set only now: when the permit cannot be asked, no SQL is shown.
               sql = refusal ? undefined : (served ?? { sql: live }).sql;
               if (refusal) {
                  // In a whole file the source may be the edit's alone, of
                  // which the served package has nothing to say.
                  const why =
                     scope === "append"
                        ? refusal.message
                        : "what the query reads is refused, is new in this text, or has not been checked yet.";
                  sqlWithheld.push({
                     severity: "warn",
                     code: COMPILE_SQL_WITHHELD_CODE,
                     message: `sql is withheld: ${why}`,
                  } as LogMessage);
               }
            } else if (queryMaterializer) {
               // The SQL is withheld, but its givens are still bound, as
               // the SQL's compile would bind them: a given with no value
               // fails the request, never only the query later. An
               // inspection: no SQL leaves it.
               await compileFacts(queryMaterializer, { givens });
            }
         } catch (error) {
            // A bad caller given surfaces as a Malloy `runtime-given-*`
            // error: a 400, not a silently omitted `sql`. The prefix is
            // pinned to Malloy's codes (as in model.ts); if renamed upstream
            // a bad given would fall through to the omit branch.
            if (isRuntimeGivenError(error)) {
               throw new BadRequestError(
                  error instanceof Error ? error.message : String(error),
               );
            }
            if (rerooted?.refined && error instanceof MalloyError) {
               throw rerooted.refusal(error);
            }
            if (error instanceof MalloyError) {
               throw error;
            }
            // Otherwise there may be no runnable query: omit `sql`.
         }
         if (sql === undefined && sqlWithheld.length === 0) {
            sqlWithheld.push({
               severity: "warn",
               code: COMPILE_SQL_WITHHELD_CODE,
               message:
                  "sql is withheld: the SQL that this query runs could not be made, or cannot be shown.",
            } as LogMessage);
         }
      }

      const readerProblem = notebookReaderProblem(
         modelName,
         fullSource,
         modelDef,
         virtualUri,
      );
      // Its positions are in the concatenated file at "append", so the lint is for a whole file only.
      const lintProblems =
         scope === "append"
            ? []
            : notebookLintProblems(modelName, fullSource, virtualUri);
      // The near-miss scan, so the editor warns where the package will; for a
      // whole file only, like the lint. Malloy's own `malformed-route` is
      // already in `model.problems`.
      const nearMissProblems: LogMessage[] =
         scope === "append"
            ? appendedIndexProblems(modelDef, ctx.callerRegion)
            : nearMissLogMessages(modelDef);
      // A parameter default publish refuses (a 424 on load), reported as the
      // compile error it is, at every scope: a saved model with one never
      // loaded, so at "append" it is the caller's new text's.
      const parameterDefaultProblems: LogMessage[] =
         undescribableParameterDefaults(modelDef).map((d) => ({
            severity: "error",
            code: PARAMETER_DEFAULT_NOT_LITERAL_CODE,
            message: d.message,
         })) as LogMessage[];
      // The checks a load runs on each compiled model (model_load_checks.ts),
      // so a file the reload refuses never compiles clean. For a whole file
      // only: "package" gets them from the reload's own worker, and an
      // appended fragment is not a model the load sees.
      const loadCheckProblems =
         scope === "file" && !base
            ? await modelLoadCheckProblems(modelMaterializer, model)
            : [];
      return {
         problems: tagProblems([
            ...(await problemsInText(model.problems, ctx.readText)),
            ...(readerProblem ? [readerProblem] : []),
            ...lintProblems,
            ...(await problemsInText(nearMissProblems, ctx.readText)),
            ...parameterDefaultProblems,
            ...loadCheckProblems,
            ...sqlWithheld,
         ]),
         sql,
      };
   } catch (thrown) {
      // The translator's plain Error is a compile problem, not a server fault.
      const error =
         translatorMalloyError(thrown) ??
         (await explainUnresolvedTables(
            thrown,
            (name) => runtime.connections.lookupConnection(name),
            ctx.readText,
         ));
      // A refined call of a view target fails the appended text's live
      // compile; the query route answers it from the copy, so it is judged
      // there, never by its live diagnostic.
      if (error instanceof MalloyError) {
         await assertViewCallAsServed(ctx);
      }
      if (error instanceof MalloyError) {
         return {
            problems: tagProblems([
               ...(await problemsInText(error.problems, ctx.readText)),
               ...(scope === "append"
                  ? []
                  : notebookLintProblems(modelName, fullSource, virtualUri)),
            ]),
         };
      }
      throw error;
   }
}

/**
 * What {@link extractCheckedModel} says of a model a load would compile: its
 * refusal as an error, worded as the load words it, and its gate warnings as
 * warnings with their codes.
 */
async function modelLoadCheckProblems(
   materializer: ModelMaterializer,
   model: MalloyModel,
): Promise<LogMessage[]> {
   try {
      const { warnings } = await extractCheckedModel(
         materializer,
         model,
         undefined,
         { recordMetrics: false },
      );
      return warnings.map(
         (w) =>
            ({
               severity: "warn",
               code: w.code,
               message: w.message,
            }) as LogMessage,
      );
   } catch (error) {
      if (error instanceof ModelCompilationError) {
         return [{ severity: "error", message: error.message } as LogMessage];
      }
      throw error;
   }
}

/**
 * Scope "package": a dry-run of every file in the package through the
 * reload worker, plus the findings a reload adds on the main thread. Nothing
 * is swapped into the served package.
 */
async function compilePackageDryRun(
   ctx: CompileContext,
): Promise<CompileSourceResult> {
   const {
      source,
      modelName,
      packageName,
      packagePath,
      pkg,
      boundManifestEntries,
   } = ctx;
   await gateReplacementOnMainThread(ctx);
   const outcome = await loadPackageInWorker(ctx);
   // A replacement's own query is refused as the query route would refuse it.
   if (source !== undefined) {
      let finalQuery: QueryMaterializer | undefined;
      try {
         finalQuery = ctx.runtime.loadModel(ctx.virtualUrl).loadFinalQuery();
      } catch {
         finalQuery = undefined;
      }
      await assertExtractReads(ctx, finalQuery);
      await assertViewCallAsServed(ctx);
   }

   // Package scope intentionally reports diagnostics from every model
   // the reload compiler sees, including files hidden from discovery.
   // It returns no rows or SQL; authorize still gates caller text.
   const { collect, problems } = problemCollector(ctx.tagProblems);
   // The findings a reload adds on the main thread (render tags; report,
   // given and drill lints). Read first: the per-file text lint below drops
   // a finding the report lint already reported.
   const { renderTagWarnings, reportWarnings } =
      await Package.lintWorkerOutcome(
         ctx.environmentName,
         packageName,
         packagePath,
         pkg.getMalloyConfig(),
         outcome,
         boundManifestEntries,
         source === undefined ? undefined : { modelPath: modelName, source },
      );
   for (const compiled of outcome.models) {
      if (compiled.problems) {
         collect(
            await problemsInText(
               compiled.problems as LogMessage[],
               ctx.readText,
            ),
            compiled.modelPath,
         );
      }
      const readerProblem =
         compiled.modelDef && compiled.modelSourceText !== undefined
            ? notebookReaderProblem(
                 compiled.modelPath,
                 compiled.modelSourceText,
                 compiled.modelDef as ModelDef,
                 compileURL(compiled.modelPath).href,
              )
            : undefined;
      if (readerProblem) collect([readerProblem], compiled.modelPath);
      if (compiled.compilationError) {
         const compilerProblems = compiled.compilationError.malloyProblems;
         if (compilerProblems) {
            collect(
               await problemsInText(
                  compilerProblems as LogMessage[],
                  ctx.readText,
               ),
               compiled.modelPath,
            );
         } else {
            collect(
               [
                  {
                     severity: "error",
                     message: compiled.compilationError.message,
                  } as LogMessage,
               ],
               compiled.modelPath,
            );
         }
      }
      // Any report-eligible file; one that did not compile carries no text
      // back, so it is read as saved (or as replaced).
      const lintText = !(
         compiled.modelPath.endsWith(".malloy") &&
         isReportEligiblePath(compiled.modelPath)
      )
         ? undefined
         : (compiled.modelSourceText ??
           (compiled.modelPath === modelName && source !== undefined
              ? source
              : (overlaidText(ctx.overlay, compiled.modelPath) ??
                (await readPackageURL(
                   packagePath,
                   pathToFileURL(path.join(packagePath, compiled.modelPath)),
                ).catch(() => undefined)))));
      if (lintText !== undefined) {
         collect(
            notebookLintProblems(
               compiled.modelPath,
               lintText,
               compileURL(compiled.modelPath).href,
            ).filter(
               (problem) =>
                  !reportedByDashboardLint(
                     problem,
                     compiled.modelPath,
                     reportWarnings,
                  ),
            ),
            compiled.modelPath,
         );
      }
   }
   for (const warning of renderTagWarnings) {
      collect(
         [warningAsProblem(warning, warning.code ?? RENDER_TAG_CODE)],
         warning.model,
      );
   }
   for (const warning of reportWarnings) {
      collect([warningAsProblem(warning, warning.code)], warning.model);
   }
   // What the load refuses or warns of the package's materialization
   // annotations (an unmergeable rollup, a table name that never builds).
   for (const problem of loadVerdictProblems(ctx, outcome, {
      withNearMiss: true,
      compileErrorsReported: true,
   })) {
      collect([problem], (problem as { model?: string }).model);
   }
   const materializationSummary = dryRunSummary(ctx, outcome);
   if (source !== undefined && outcome.replacementMatchedExisting === false) {
      collect(
         [
            {
               severity: "warn",
               message:
                  `No existing package file exactly matched ` +
                  `"${modelName}"; the source was validated as a new ` +
                  `file and did not replace another model.`,
            } as LogMessage,
         ],
         modelName,
      );
   }
   return {
      problems,
      ...(materializationSummary && { materializationSummary }),
   };
}

/**
 * The dry run's plan as the materialization summary rows, judged against
 * the tables the served package has bound; none when the plan was not
 * derived (a model did not compile, or the compile ran out of time).
 */
function dryRunSummary(
   ctx: CompileContext,
   outcome: Awaited<ReturnType<typeof loadPackageInWorker>>,
): MaterializationSummary | undefined {
   const workerPlan = outcome.buildPlan;
   if (!workerPlan?.ok) return undefined;
   const { plan, persistedViews, refusedRollups } = workerPlan.packagePlan;
   // Mapped as every surface maps it: package-relative, no server paths.
   return ctx.pkg
      .materialization()
      .materializationSummary({ plan, persistedViews, refusedRollups });
}

/**
 * Gate the caller's replacement once on the main thread. The full
 * package compile runs in the load worker, but authorization
 * probes use the package's live connection/config and must remain
 * on this side of the worker boundary.
 */
async function gateReplacementOnMainThread(ctx: CompileContext): Promise<void> {
   const { source, gateModel, runtime, virtualUrl } = ctx;
   if (source === undefined || !gateModel) return;
   try {
      const materializer = runtime.loadModel(virtualUrl);
      await materializer.getModel();
      let finalQuery: QueryMaterializer | null = null;
      try {
         finalQuery = materializer.loadFinalQuery();
      } catch {
         // No runnable query in the replacement text.
      }
      if (finalQuery) {
         await gateCompiledRunnable(ctx, gateModel, finalQuery);
      }
   } catch (error) {
      // Compiler diagnostics come back from the worker; authorization
      // denials propagate.
      if (!(error instanceof MalloyError) && !translatorMalloyError(error)) {
         throw error;
      }
   }
}

/**
 * Use the exact worker path a reload uses: dotfiles are ignored,
 * both .malloy and .malloynb files are compiled, CPU work is kept
 * off the event loop, and the worker's timeout bounds the request.
 * This does not swap the returned models into the served package.
 */
async function loadPackageInWorker(ctx: CompileContext) {
   const { source, modelName } = ctx;
   // The load's own split: compile, manifest and extract declaration errors
   // keep their 4xx, and only an infrastructure failure reads as an outage.
   return loadOutcomeOrThrow(
      getPackageLoadPool().loadPackage({
         upstreamSchemas: ctx.pkg.upstreamSchemaReader(),
         targetContainers: readTargetContainers,
         packagePath: ctx.packagePath,
         packageName: ctx.packageName,
         environmentName: ctx.environmentName,
         malloyConfig: ctx.pkg.getMalloyConfig(),
         defaultConnectionName: "duckdb",
         buildManifest: ctx.boundManifestEntries,
         collectProblems: true,
         // The load's materialization verdict is read off this plan, with
         // its `#(index)` freshness checks.
         computeBuildPlan: true,
         withIndexFreshness: true,
         ...(ctx.pkg.getVersionId() !== undefined
            ? { publishedVersion: true }
            : {}),
         ...ctx.pkg.storedAddressVersion(),
         // The lint below reports the entities' findings, as a reload does.
         withEntities: true,
         replacement:
            source === undefined ? undefined : { modelPath: modelName, source },
         ...(ctx.overlay
            ? {
                 overlay: ctx.overlay.map((file) => ({
                    modelPath: file.path,
                    source: file.content,
                 })),
              }
            : {}),
      }),
   );
}

/**
 * One problems array for the package dry-run, tagged and de-duplicated by
 * model, position, severity and message.
 */
function problemCollector(
   tagProblems: (problems: LogMessage[]) => TaggedLogMessage[],
): {
   problems: TaggedLogMessage[];
   collect: (batch: LogMessage[], fallbackModel?: string) => void;
} {
   const seen = new Set<string>();
   const problems: TaggedLogMessage[] = [];
   const collect = (batch: LogMessage[], fallbackModel?: string): void => {
      for (const problem of tagProblems(batch)) {
         const problemUrl = (problem as { at?: { url?: string } }).at?.url;
         const tagged =
            problem.model === undefined &&
            problemUrl === undefined &&
            fallbackModel !== undefined
               ? { ...problem, model: fallbackModel }
               : problem;
         const start = (
            tagged as {
               at?: {
                  range?: {
                     start?: { line?: number; character?: number };
                  };
               };
            }
         ).at?.range?.start;
         const key = `${tagged.model ?? problemUrl ?? ""}|${
            start?.line ?? -1
         }|${start?.character ?? -1}|${tagged.severity}|${tagged.message}`;
         if (seen.has(key)) continue;
         seen.add(key);
         problems.push(tagged);
      }
   };
   return { problems, collect };
}

// Keeps its own severity, so a broken dashboard makes the compile an error.
// No position, so the subject leads the message; otherwise two views with
// the same finding would de-duplicate into one.
function warningAsProblem(
   warning: Awaited<
      ReturnType<typeof Package.lintWorkerOutcome>
   >["renderTagWarnings"][number],
   code: string | undefined,
): LogMessage {
   return {
      severity: warning.severity ?? "warn",
      message: warning.subject
         ? `${warning.subject}: ${warning.message}`
         : warning.message,
      ...(code !== undefined ? { code } : {}),
   } as LogMessage;
}

/**
 * The index rule's and the `#(column)` check's findings on the caller's
 * appended text only, as errors, outputs included, as the load reports
 * them: the saved model's own notes are its load's to report.
 */
function appendedIndexProblems(
   modelDef: ModelDef,
   region: CallerRegion | undefined,
): LogMessage[] {
   if (region?.kind !== "span") return [];
   const appended = authoredNotes(modelDef).filter(
      (note) =>
         !note.accessOnly &&
         note.at?.url === region.url &&
         note.at.range.start.line >= region.fromLine,
   );
   const columnFindings = appended.flatMap((note) =>
      routeOfNote(note.text.trimStart()) === "column"
         ? readColumnNote(note.text, note.at).findings
         : [],
   );
   return [...indexRuleFindings(appended), ...columnFindings].map(
      (finding) =>
         ({
            message: `${finding.message}; ${finding.rewrite}`,
            severity: findingSeverity(finding),
            code: finding.code,
            ...(finding.at ? { at: finding.at } : {}),
         }) as LogMessage,
   );
}

/**
 * The near-miss scan's findings on a compiled file: a misspelled gate as an
 * error, since the load refuses it, and every other finding with the load's
 * outcome.
 */
export function nearMissLogMessages(modelDef: ModelDef): LogMessage[] {
   const notes = authoredNotes(modelDef);
   const gates: LogMessage[] = notes.flatMap((note) => {
      const message =
         note.output || note.accessOnly ? undefined : gateNearMissOf(note.text);
      return message === undefined
         ? []
         : [
              {
                 message,
                 severity: "error" as const,
                 code: ANNOTATION_GATE_NEAR_MISS_CODE,
                 ...(note.at ? { at: note.at } : {}),
              } as LogMessage,
           ];
   });
   // A finding that fails the load (a near miss of a materialization route or
   // of one that governs access or classification, an invalid `#(column)`, a misplaced or unparseable note on an owned
   // route) is the error it is; any other near miss is a warning. A prefix
   // Malloy cannot route is Malloy's own compile warning already.
   const refused = new Set(
      gates.flatMap(({ at }) => (at ? [notePositionKey(at)] : [])),
   );
   const warnings = withRunFindings(
      annotationNearMisses(notes, { givens: givenNotes(modelDef) }),
      modelDef,
   )
      .filter(
         (finding) =>
            finding.code !== ANNOTATION_MALFORMED_ROUTE_CODE &&
            !(finding.at && refused.has(notePositionKey(finding.at))),
      )
      .map((finding) => ({
         message: `${finding.message}; ${finding.rewrite}`,
         severity: findingSeverity(finding),
         code: finding.code,
         ...(finding.at ? { at: finding.at } : {}),
      }));
   return [...gates, ...warnings];
}
