// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Wire protocol between the main thread (`PackageLoadPool`) and a
 * package-load worker thread.
 *
 * The worker does the CPU-bound bulk of `Package.create` off the main event
 * loop: read the manifest, compile every `.malloy` / `.malloynb`, and return
 * a structured-clonable POJO with everything the main thread needs to
 * reconstitute a live `Package`. The main thread builds its own
 * `MalloyConfig` (native handles cannot cross the boundary) and hydrates each
 * model from `modelDef` on first query, never recompiling.
 *
 * Embedded database probing stays on the main thread: it is IO-bound, and
 * duckdb-native cannot be loaded into more than one isolate of a process
 * (Bun crash 0x20131).
 *
 * Per-model compile failures come back in-band on
 * `SerializedModel.compilationError`; whole-package failures come back as
 * `LoadPackageError`, which `Package.loadViaWorker` rewraps as a 503 (there
 * is no in-process fallback).
 *
 *   main  ──▶ worker:  LoadPackageRequest, CompileServedCopyRequest,
 *                      MakeSavesRequest, ShutdownRequest, *Response (correlated by requestId)
 *   worker ──▶ main:   LoadPackageResult | LoadPackageError,
 *                      CompileServedCopyResult, MakeSavesResult, ReadyMessage,
 *                      WorkerLogMessage, and the proxy requests
 *                      (connection metadata, schema fetches, non-file URLs)
 *
 * Messages are structured-cloned, which is cheaper than JSON for multi-MB
 * modelDefs and PRESERVES INTERNAL ALIASING. `#(authorize)` enforcement
 * depends on that: an inherited gate is recognized by its note object being
 * shared by reference, so a JSON transport would turn every such check into a
 * fail-closed deny.
 */

import type { VersionFiles } from "../../versions/package_content_hash";
import type { IndexFreshnessFact } from "../../materialization/domain/freshness_facts";
import type { VersionContract } from "../../inputs/contract";
import type { CheckRead, FindingDraft } from "../../inputs/binding_check";
import type { SerializedNotebookCell } from "./notebook_cell_wire";
import type { AuthorSqlInventory } from "../../model/author_sql_inventory";
import type { DeclaredTexts } from "../../model/declared_texts";
import type { PhysicalTableRead } from "../../model/physical_table_reads";
import type {
   AnnotationFinding,
   PackageAnnotationFinding,
} from "../../core/annotations/annotation_reader";
import type {
   EligibilityRefusals,
   PackagePlan,
} from "../../materialization/domain/package_plan";
import type { PlanDiagnostic } from "../../materialization/domain/plan_diagnostic";
import type { SQLSourceDef, TableSourceDef } from "@malloydata/malloy";
import type {
   PackageMaterializationConfig,
   PackageScope,
} from "../../core/package_manifest";
import type { PackageRetrievalSettings } from "../package_retrieval_settings";
import type { ApiPackageWarning } from "../../governance/classification";
import type { DeprecatedManifestKey } from "../../deprecated/manifest_keys";
import type { ModelEntitiesPlan } from "../../entities/plan";
import type { WorkerIndexReach } from "../../materialization/domain/index_upstreams";
import type {
   UpstreamSchemaReadings,
   UpstreamTable,
} from "../../materialization/domain/upstream_schemas";
import type {
   TargetContainer,
   TargetContainerReadings,
} from "../../materialization/domain/target_containers";
import type { PackageWorkflowsWire } from "../../skills/package_workflows";

/**
 * Version of this wire protocol. The worker stamps it on every
 * {@link LoadPackageResult}, and the pool refuses a result carrying any other
 * value (see `checkLoadPackageResult`), so a worker bundle built from another
 * revision fails its load loudly instead of being hydrated through a blind
 * cast. Bump it whenever a change to these shapes would make an older or newer
 * peer misread a message.
 *
 * 2: `SerializedModel.entities`, the model's entities plan
 * (`LoadPackageRequest.withEntities`).
 *
 * 3: `SerializedModel.governsAccess`.
 *
 * 4: every field of a build plan's outcome is sent, so
 * the pool reads none as missing.
 *
 * 5: the served-copy compile job ({@link CompileServedCopyRequest}).
 *
 * 6: the build plan is sent as its `PackagePlan` (its tables, builds and
 * addresses as data), and the pre-aggregation companion fields are gone.
 *
 * 7: a refreshing load (`LoadPackageRequest.refreshTimestamp`), the schema
 * keys it refetched (`LoadPackageResult.refreshedSchemaKeys`), and
 * {@link ForgetSchemasMessage}.
 *
 * 8: the upstream-schema read ({@link UpstreamSchemasRequest}), and a build
 * plan's `upstreamSchemas`.
 *
 * 9: the target-container read ({@link TargetContainersRequest}).
 *
 * 10: a served-copy compile's `virtualMap`
 * ({@link CompileServedCopyRequest.virtualMap}).
 *
 * 11: a build plan's findings (`WorkerBuildPlan.diagnostics`), in place of
 * its `digestSkipped`, and each model's sent as collected
 * ({@link WorkerPlanFindingsMessage}).
 *
 * 12: the skills walk ({@link LoadPackageRequest.readWorkflows}, which carries
 * the bundled skills' names): the walk of the manifest's `skillSets` and
 * `workflows`, read as one declaration, as wire data, or why it could not
 * finish (`unavailable`), the declaration's refusal (`declarationRefusal`) and
 * each listed file's `binary` flag ({@link WorkflowsRead}, `workflowsRead`);
 * and the serving identity's `sourceContentSha`, which the worker hashes and
 * ships whole. They replace `packageMetadata.workflows`.
 *
 * 13: the reach of each indexed source (`LoadPackageResult.indexReach`),
 * computed here so the main thread only matches and renders it.
 *
 * 14: `SerializedModel.annotationFindings`.
 *
 * 15: `SerializedModel.authorSql`.
 *
 * 16: `LoadPackageRequest.refuseInvalidAnnotations` and
 * `LoadPackageResult.refused`.
 *
 * 17: `SerializedModel.physicalTableReads`.
 *
 * 18: `ConnectionMetadataRequest.defaulted`.
 *
 * 19: a version's input contracts: `LoadPackageRequest.inputs`,
 * `LoadPackageResult.inputs` and `UpstreamSchemasRequest.current`
 * (docs/inputs.md).
 *
 * 20: `LoadPackageResult.indexFreshness`.
 *
 * 21: `ConnectionMetadata.extractAddresses` and `ConnectionMetadata.movesTo`.
 *
 * 22: `SerializedError.isBadRequest`.
 *
 * 23: a version's compile answers from its contract in every mode:
 * `LoadInputsRequest.mode` is gone, a served copy's job carries the
 * contract ({@link CompileServedCopyRequest.contract}), and
 * `ConnectionMetadata.extractAddresses` names each address's target.
 *
 * 24: the binding check runs on the main thread (run_binding_check.ts): a load
 * returns what each input is bound to (`LoadInputsResult.reads`), and
 * `LoadInputsRequest.unchecked` and `checkFile` and
 * `LoadInputsResult.checked` are gone.
 *
 * 25: the worker sends a {@link WorkerModelCompiledMessage} for each model it
 * compiles.
 *
 * 26: {@link MakeSavesRequest} and {@link ReadInputsRequest}.
 */
export const PACKAGE_LOAD_PROTOCOL_VERSION = 26;

/**
 * What a load does about a published version's input contracts
 * (docs/inputs.md, §2).
 */
interface LoadInputsRequest {
   /**
    * Capture the version's inferred contract from what this compile reads
    * (a publish, its dry run, or a version's first load with no contract),
    * and return it (`LoadPackageResult.inputs.contract`).
    */
   capture?: boolean;
   /**
    * The version's stored contract, in the machine form (docs/inputs.md,
    * §8). The compile answers every input it holds from it, and reads none
    * of them.
    */
   contract?: VersionContract;
   /** The `contractLargeColumns` setting, read on the main thread. */
   contractLargeColumns?: number;
}

/** What a load returns about a version's input contracts. */
export interface LoadInputsResult {
   /** The contract this load captured, in the machine form. */
   contract?: VersionContract;
   /** Why a capture that was asked for returned no contract; the load itself stands. */
   captureError?: string;
   /** A capture's findings (docs/inputs.md, §2); the main thread gives each its `id`. */
   findings?: FindingDraft[];
   /** Each input the compiled models read: what the binding check reads. */
   reads?: CheckRead[];
}

// ──────────────────────────────────────────────────────────────────────
// Direction: main ──▶ worker (load-package job)
// ──────────────────────────────────────────────────────────────────────

/**
 * Connection metadata the worker needs to construct a stub `InfoConnection`,
 * requested lazily on the first `lookupConnection(name)` (see
 * {@link ConnectionMetadataRequest}).
 */
export interface ConnectionMetadata {
   name: string;
   dialectName: string;
   /**
    * The connection's configured type (`postgres`, `duckdb`, `ducklake`, ...),
    * which the build plan's `storage=` eligibility reads; absent when the main
    * thread recorded none.
    */
   connectionType?: string;
   /**
    * A `publisher` proxy's remote connection type, as the main thread
    * recorded it (connection_type.ts, `remoteConnectionTypeOf`); absent for
    * any other connection.
    */
   remoteConnectionType?: string;
   /** The schemas SQL on the connection may name; present only when it is configured `managed`. */
   managedSchemas?: string[];
   /**
    * The qualified address (`<destination>.<schema>.<address>`) the
    * connection answers each of its package's extract targets at, as
    * `[target, address]`, both lower case: present only on a connection
    * bound to the package's extracts. A table answered
    * at one of these is the extract binder's, which the binding check does
    * not read; any other table answered at another path than the one asked
    * (a DuckLake table read under its catalog, a table a managed connection
    * moves) is an input like any other.
    */
   extractAddresses?: [string, string][];
   /**
    * How the connection moves an ordinary table to its storage destination
    * (`destinationTablePath`): present only on a connection bound to its
    * package's extracts that has a destination. The worker derives from it
    * the path a table is read at, so the version's contract answers that
    * read under enforce.
    */
   movesTo?: { destination: string; schemas: string[] };
   digest: string;
   /**
    * The connection's `storedIdentity/1`, read on the main thread from the
    * connection as built (`connectionStoredIdentity`), which its stored
    * tables' text addresses hash; absent when it could not be read, so they
    * have none.
    */
   storedIdentity?: string;
   /**
    * Identifies the main thread's connection instance, so the worker's schema
    * cache is dropped when an edit replaces it. The digest alone does not
    * change on every edit.
    */
   generation: number;
}

export interface LoadPackageRequest {
   type: "load-package";
   requestId: string;
   /** Absolute path to the package directory on disk. */
   packagePath: string;
   /** Logical package name (used in metric labels + log fields). */
   packageName: string;
   /**
    * The environment the package loads into. Scopes the worker's schema
    * cache, so environments never share schemas.
    */
   environmentName: string;
   /** Default connection name, passed verbatim to Malloy. */
   defaultConnectionName: string | null;
   /** Optional row-build manifest passed through to Malloy Runtime. */
   buildManifest?: unknown;
   /**
    * In-memory replacement for a package compile dry-run: this text is read
    * instead of the named file (or added, if the path is new), without
    * touching disk.
    */
   replacement?: { modelPath: string; source: string };
   /**
    * More in-memory files for a package compile dry-run (a request's `files`
    * overlay), read the same way as `replacement`.
    */
   overlay?: { modelPath: string; source: string }[];
   /**
    * The text each named file compiles as, in place of the text it is read
    * as (the disk's, or the replacement's and overlay's): extract targets
    * answered from their stored copies (extracts/extract_binding.ts,
    * `rerootedFiles`). Below the text a load records, so a model's source
    * text and its files' digests stay the file's own.
    */
   rewrites?: { modelPath: string; source: string }[];
   /**
    * Set when the package has an extract binding: the files its extract scan
    * read, each with its text's digest (extracts/extract_scan.ts,
    * `boundExtractFiles`). The compile refuses any other text it reads that
    * holds an extract note.
    */
   extractBound?: { modelPath: string; sha256: string }[];
   /**
    * The stored sources over extract readers the package's extract scan
    * found (reason `extract_reader_stored`): the worker's plan refuses each
    * alone, under its own mechanism's `*-not-built` code.
    */
   extractReaderStored?: {
      modelPath: string;
      sourceName: string;
      line: number;
      message: string;
   }[];
   /** Include non-fatal compiler diagnostics in SerializedModel results. */
   collectProblems?: boolean;
   /**
    * Derive the package's persist build plan from this compile and return it
    * as `LoadPackageResult.buildPlan`. Only meaningful without a
    * `buildManifest`: the plan describes the canonical build, not SQL a bound
    * manifest has rewritten.
    */
   computeBuildPlan?: boolean;
   /**
    * Refuse the load here when the package's invalid annotations would fail
    * it (`LoadPackageResult.refused`), so the main thread does not hydrate a
    * package it then refuses. Needs `computeBuildPlan`.
    */
   refuseInvalidAnnotations?: boolean;
   /**
    * Walk the compiled models' `#(index)` dimensions for the freshness
    * checks a package compile runs (`LoadPackageResult.indexFreshness`).
    * Only a compile reads them, so a served load skips the walk. Needs
    * `computeBuildPlan`.
    */
   withIndexFreshness?: boolean;
   /**
    * How long into the job the worker keeps doing optional work for the main
    * thread (render-tag results, entities, build plan). Checked before each
    * render-tag target and each model's plan parts; past it, the
    * remaining work (and the plan, once any model's parts are missing) is left
    * to the main thread. The pool's jobLimitMs adds room for it.
    */
   mainThreadWorkBudgetMs: number;
   /**
    * The package is a published version (its version owns its runs' tables
    * when its scope is `"version"`), so its tables take readable names whose
    * hash covers the version, which decides which sources share a table.
    * Absent: unversioned, whose `name=`s are written as given.
    */
   publishedVersion?: boolean;
   /**
    * The published version it is, and the file manifest it was published
    * with, which its stored tables' text addresses fold for the files they
    * read (`storedAddressPortOf`), as a run's plan folds them. Absent:
    * unversioned, whose files fold by path.
    */
   version?: {
      versionId: string;
      files?: VersionFiles;
      /** See `StoredAddressPort.keepsUntyped`. */
      keepsUntyped?: boolean;
   };
   /**
    * Plan each `publisher` proxy as the host connection it stands for
    * (`CompiledBuildPlan.proxiedConnections`). Decided on the main thread
    * by the package load pool for every job that plans (`plansProxiesAsHost`
    * in service/core/simulation.ts). Absent: proxies plan as proxies.
    */
   planProxiesAsHost?: boolean;
   /**
    * Plan each `.malloy` model's entities for the main thread to resolve (see
    * SerializedModel.entities). Set by the loads that compute the package's
    * entities: a load that serves it, and the package-scope compile.
    */
   withEntities?: boolean;
   /**
    * Set by an explicit refresh (a reload, a publish): every table and SQL
    * schema the load reads is fetched again, once, with this stamp as its
    * `refreshTimestamp`, replacing the worker's cached entry and the main
    * thread connection's. Absent, the load reads cached schemas.
    */
   refreshTimestamp?: number;
   /**
    * Walk the package's skill sets and workflows, and hash the files its
    * serving identity covers, in this job (`workflowsRead`,
    * `sourceContentSha`): the main thread then only adopts them. Set by the
    * loads that install a package; every other job skips the walk. Carries the
    * names of the skills this server bundles, which the walk flags a package
    * skill of the same name against.
    */
   readWorkflows?: { bundledSkillNames: readonly string[] };
   /** See {@link LoadInputsRequest}; only for a published version. */
   inputs?: LoadInputsRequest;
}

// ──────────────────────────────────────────────────────────────────────
// Direction: worker ──▶ main (load-package result)
// ──────────────────────────────────────────────────────────────────────

/**
 * Wire shape for one compiled model: what a main-thread `Model` constructor
 * needs, minus the `ModelMaterializer`, which binds to native handles.
 */
export interface SerializedModel {
   /** Path relative to the package root, forward-slash normalized. */
   modelPath: string;
   modelType: "model" | "notebook";
   /** Set when the model compiled. A `ModelDef`, wire-typed `unknown`. */
   modelDef?: unknown;
   /** Precomputed `modelDefToModelInfo(modelDef)`, so the main thread does not derive it. */
   modelInfo?: unknown;
   sourceInfos?: unknown[];
   sources?: unknown[];
   queries?: unknown[];
   filterMap?: Array<[string, unknown[]]>;
   givens?: unknown[];
   /** Notebook (.malloynb) only — per-cell pre-extracted info. */
   notebookCells?: SerializedNotebookCell[];
   /**
    * The model file's text EXACTLY as this compile read it, so `get_context`
    * can slice view definitions at the IR's `DocumentLocation` coordinates.
    * Re-reading the file is not equivalent: a stale package's coordinates
    * belong to the pre-edit text. `.malloy` models only.
    */
   modelSourceText?: string;
   /**
    * The text the compiler was handed for the model file, when the load
    * re-rooted it (an extract's readers) and so it differs from
    * {@link modelSourceText}: the IR's locations index this text, so
    * discovery slices code out of it. Absent for a file compiled as it is.
    */
   modelCompiledText?: string;
   /** Of a saved model, {@link DeclaredTexts}. */
   declaredTexts?: DeclaredTexts[];
   /** Accumulated dataStyles from sibling `.styles.json` files. */
   dataStyles?: unknown;
   /** Wall-clock ms spent compiling this single model in the worker. */
   compileDurationMs?: number;
   /** Non-fatal compiler diagnostics emitted while compiling this model. */
   problems?: unknown[];
   /** Set when the model failed to compile. */
   compilationError?: SerializedError;
   /**
    * Non-fatal gate findings at load (`GateLoadWarning`), logged by the main
    * thread and carried on the package's warnings: a gate inherited (judged
    * by shared note object, not by text) at an entry point where it cannot be
    * expressed, so that entry point denies every request
    * (`Model.resolveGateShape`), or a source-line gate that reads no given or
    * negates a membership test. The model still serves.
    */
   gateWarnings?: { sourceName: string; code: string; message: string }[];
   /**
    * Prepared `Malloy.Result`s for the model's render-tag targets, for the
    * main thread's tag validation (the renderer cannot load in the worker,
    * and preparing is the expensive part). One entry per target reached, in
    * order; `result` absent means it failed to prepare. The main thread
    * prepares any targets after the last entry itself.
    */
   renderTagResults?: { label: string; result?: unknown }[];
   /**
    * SHA-256 of `renderTagResults` as JSON, set only when they cover every
    * render-tag target. The results are the whole input of the tag check, so
    * the main thread keys its findings cache on this digest and skips the
    * check for a model it has already judged. It
    * covers what model text alone would miss: a table whose schema changed
    * under the same text prepares different results.
    */
   renderTagResultsDigest?: string;
   /**
    * The model's entities, planned before its sources' queryability is known
    * (`service/entities/plan.ts`); the main thread resolves it against the
    * query route. Absent when not asked for (`withEntities`), when the model
    * did not compile, or when the work budget ran out first: the main thread
    * then plans it itself.
    */
   entities?: ModelEntitiesPlan;
   /**
    * Whether `modelDef` governs access (`governsAccess` in
    * model/ir/array_query.ts), answered here so the main thread never
    * walks a model that governs nothing; it notes this on the hydrated
    * `modelDef`. Absent when the model did not compile.
    */
   governsAccess?: boolean;
   /**
    * The model's annotation findings (`modelAnnotationFindings` in
    * service/model/model_annotation_findings.ts), scanned here so the main thread never
    * walks the IR for them. Positions are as compiled: a notebook's are
    * placed at their cell's line by the main thread. Absent when the model
    * did not compile.
    */
   annotationFindings?: AnnotationFinding[];
   /**
    * The model's author SQL (`authorSqlInventory` in
    * service/model/author_sql_inventory.ts), read here so the main thread never
    * walks the IR for it; it only parses what this lists. Absent when the
    * model did not compile.
    */
   authorSql?: AuthorSqlInventory;
   /**
    * The model's reads of a table by a name Publisher may give one it writes
    * (`physicalTableReads` in service/model/physical_table_reads.ts), found here so
    * the main thread never walks the IR for them. Absent when the model did
    * not compile.
    */
   physicalTableReads?: PhysicalTableRead[];
}

export type { SerializedNotebookCell } from "./notebook_cell_wire";

/** The package's skill sets and workflows as the worker walked them: what the serving identity installs, with no file left for the main thread to read. */
export interface WorkflowsRead {
   walk: PackageWorkflowsWire;
}

export interface LoadPackageResult {
   type: "load-package-result";
   requestId: string;
   /** The sender's {@link PACKAGE_LOAD_PROTOCOL_VERSION}. */
   protocolVersion: number;
   packageMetadata: {
      name?: string;
      description?: string;
      location?: string;
      explores?: string[];
      queryableSources?: "declared" | "all";
      manifestLocation?: string | null;
      materialization?: PackageMaterializationConfig | null;
      scope?: PackageScope;
      /** Manifest-shape deprecations the load tolerated (e.g. a root-level `scope`). */
      manifestWarnings?: string[];
      /** Deprecated publisher.json keys the manifest declares, at any value. */
      deprecatedManifestKeys?: DeprecatedManifestKey[];
      /** The manifest's `retrieval` block, validated, with prompt files read. */
      retrieval?: PackageRetrievalSettings;
      /** Findings with a code the manifest raised (a key an earlier release read). */
      manifestFindings?: ApiPackageWarning[];
      /** The manifest's workflows, read; present only for a job with `readWorkflows`. */
      workflowsRead?: WorkflowsRead;
   };
   models: SerializedModel[];
   /** Whether the replacement path exactly matched an enumerated package file. */
   replacementMatchedExisting?: boolean;
   /**
    * A refreshing load's refetched schema-cache keys, which the pool tells
    * the other workers to forget (see {@link ForgetSchemasMessage}).
    */
   refreshedSchemaKeys?: string[];
   /**
    * The sha256 of every `file:` text this load's compiles read, failed
    * compiles' included, by normalized URL (`job_files.ts` `urlKey`). A
    * reload keeps a file's last good model only when every file that model
    * read is unchanged since it compiled, so a recompile that fails on an
    * author's edit is never mistaken for one that failed on a dropped table.
    */
   fileDigests?: Record<string, string>;
   /**
    * The sha256 of each `.malloynb` notebook this load compiled, by
    * normalized URL. Apart from {@link fileDigests}, which keep a last good
    * model serving: a reload installs its recompile only when both match what
    * the load's gates passed.
    */
   notebookDigests?: Record<string, string>;
   /**
    * The sha256 over what the package serves: each model's text this load's
    * compile read (`UNREADABLE_SHA` for one it could not read), each file the
    * walk read, and the declaration. Present only for a job with
    * `readWorkflows`.
    */
   sourceContentSha?: string;
   /** Wall-clock ms inside the worker for the full package load. */
   loadDurationMs: number;
   /**
    * Per-load timing breakdown (subset of {@link loadDurationMs}; the
    * remainder is worker setup + post-compile extraction). See
    * `rpc_wait_accountant.ts` for how compile time is separated from I/O.
    */
   timings: {
      /**
       * Compile-region wall-clock minus time awaiting proxied schema fetches:
       * a ceiling on compile CPU. Includes the work prepared for the main
       * thread, not the build plan's final derivation.
       */
      compileDurationMs: number;
      /** Wall-clock awaiting proxied connection schema fetches (union). */
      schemaFetchDurationMs: number;
      /** Number of proxied connection schema fetches the load drove. */
      schemaFetchCount: number;
      /** Schema requests answered from the worker's own cache. */
      schemaCacheHits?: number;
      /** Translations the load stored for its models' imports. */
      translationsStored?: number;
      /** Imports answered from a translation the load had stored. */
      translationsReused?: number;
   };
   /**
    * Present when `computeBuildPlan` was set and every model compiled and
    * reached its companion before `mainThreadWorkBudgetMs`; otherwise the
    * main thread derives the plan.
    */
   buildPlan?: WorkerBuildPlan;
   /**
    * The reach of each source an `#(index)` dimension of the worker's
    * entities plans is on (`BuildPlan.indexes`), walked here rather than on
    * the main thread, with what it was computed against. Absent when the
    * load planned no entities or found no indexed dimension; the main
    * thread walks any source it lacks.
    */
   indexReach?: WorkerIndexReach;
   /**
    * Each `#(index)` dimension the compiled models declare, with its
    * freshness keys and whether its source has a stored table, for the
    * freshness checks a package compile runs (`indexFreshnessFactsOf`),
    * walked here rather than on the main thread. Absent when the job did
    * not ask for it (`withIndexFreshness`) or the worker derived no build
    * plan.
    */
   indexFreshness?: IndexFreshnessFact[];
   /**
    * Set for a `refuseInvalidAnnotations` job the load gate refuses, with
    * `models` empty: what the main thread fails the load with.
    */
   refused?: LoadRefusal;
   /** See {@link LoadInputsResult}; present when the request asked about inputs. */
   inputs?: LoadInputsResult;
   /**
    * Every schema the compile read came from the contract the request carried:
    * what the compile found is then the version's own, never the warehouse's
    * as it is now. Absent otherwise.
    */
   compiledFromContract?: true;
}

/**
 * A load its invalid annotations refuse (load_refusal.ts): the load gate's
 * text, and each model's author SQL, which the main thread judges first, as
 * the load gates do.
 */
export interface LoadRefusal {
   /** `Package.formatLoadGateText` of the package; never empty. */
   gateText: string;
   /** Each model's `SerializedModel.authorSql`, in the package's model order. */
   authorSql: [modelPath: string, sql: AuthorSqlInventory][];
}

/**
 * A log entry written while a job ran in the worker, forwarded as written so
 * it reaches the main thread's OpenTelemetry pipeline even if the job later
 * times out or crashes.
 */
export interface WorkerLogMessage {
   type: "log";
   jobId: string;
   /** The package the job loads, added to the entry's meta. */
   packagePath: string;
   level: string;
   message: string;
   /** The entry's other fields, an error's message and stack among them. */
   meta: Record<string, unknown>;
}

/**
 * A load's build-plan findings, sent as each model's plan is collected, so
 * a job that times out or fails, whose plan never comes back, keeps them
 * (`unreturned_plan_findings.ts`). A plan that does come back carries them
 * all again in `WorkerBuildPlan.diagnostics`, and these are dropped.
 */
export interface WorkerPlanFindingsMessage {
   type: "plan-findings";
   jobId: string;
   diagnostics: PlanDiagnostic[];
}

/**
 * One model compile of the job, sent as it starts, so a job that fails or
 * times out has counted those it made (`model_compiles.ts`).
 */
export interface WorkerModelCompiledMessage {
   type: "model-compiled";
   jobId: string;
}

/**
 * An unhandled promise rejection caught in the worker, reported so the main
 * thread logs it and counts it in `publisher_unhandled_rejection_total`. The
 * worker's own logger has no job context in a rejection listener (Bun's
 * AsyncLocalStorage is empty there), so a log written in place would carry no
 * job and reach only the worker's stdout.
 */
export interface WorkerUnhandledRejectionMessage {
   type: "unhandled-rejection";
   message: string;
   stack?: string;
}

/**
 * The package build plan derived from this compile, so the main thread need
 * not compile again. `durationMs` is a ceiling (other compiles interleave). A
 * failure fails the plan, not the load.
 */
export type WorkerBuildPlan =
   | {
        ok: true;
        /** Its eligibility refusals are counted on it (`eligibilityRefused`). */
        packagePlan: PackagePlan<PackageAnnotationFinding>;
        durationMs: number;
        /** What the derivation found, for the main thread to log and count. */
        diagnostics: PlanDiagnostic[];
     }
   | {
        ok: false;
        error: string;
        durationMs: number;
        /** What the derivation found before it failed. */
        diagnostics: PlanDiagnostic[];
        /** Refusals counted before the derivation failed. */
        eligibilityRefused: EligibilityRefusals;
     };

export interface LoadPackageError {
   type: "load-package-error";
   requestId: string;
   error: SerializedError;
}

/**
 * Error wire shape: `Error` instances do not cross `postMessage` reliably
 * (Bun and Node differ on the stack), so a payload is reconstituted.
 */
export interface SerializedError {
   name: string;
   message: string;
   stack?: string;
   /** Set when the error originated as a Malloy `MalloyError`. */
   malloyProblems?: unknown[];
   /** Set when the error originated as `ModelCompilationError`. */
   isCompilationError?: boolean;
   /** Set when the error originated as `PackageManifestError`. */
   isManifestError?: boolean;
   /** A `PackageManifestError`'s status when it is not the default 424. */
   manifestStatus?: 400;
   /**
    * Set when the error originated as a plain `BadRequestError` (a load
    * refusal of the package's text, such as a gate with no condition), so it
    * answers 400 on the main thread too.
    */
   isBadRequest?: boolean;
   /** Errno fields, so the receiver can recognize a refused filesystem access. */
   errno?: SerializedErrno;
}

interface SerializedErrno {
   code: string;
   syscall?: string;
   path?: string;
}

// ──────────────────────────────────────────────────────────────────────
// The served-copy compile job (main ──▶ worker ──▶ main)
// ──────────────────────────────────────────────────────────────────────

/**
 * Compile one pass of a model's served copy (served_copy_serve.ts): the
 * package's model over the re-rooted files, read in place of the package's
 * own. The main thread writes the files and hydrates the `modelDef` that
 * comes back; connections are proxied, as for a package load, against the
 * served copy's own connections (the package's, and its storage
 * destinations under their aliases).
 */
export interface CompileServedCopyRequest {
   type: "compile-served-copy";
   requestId: string;
   /** Absolute path to the package directory on disk. */
   packagePath: string;
   /** Scopes the worker's schema cache, as {@link LoadPackageRequest.environmentName}. */
   environmentName: string;
   /** The model the copy is of, relative to the package. */
   modelPath: string;
   /** The connection an unnamed lookup resolves to. */
   defaultConnectionName: string | null;
   /** The re-rooted files, each keyed by its overlay key (`overlay_key.ts`). */
   files: [string, string][];
   /** See {@link LoadPackageRequest.extractBound}. */
   extractBound?: { modelPath: string; sha256: string }[];
   /**
    * The copy's `virtualMap` (connection -> handle -> table path), which a
    * `.sql()` source's `%{}` of a re-rooted source reads at compile time.
    */
   virtualMap?: [string, [string, string][]][];
   /**
    * The version's stored input contract (docs/inputs.md, §8): the copy
    * compiles every read it holds from it, as the version's load does.
    */
   contract?: VersionContract;
}

/**
 * A served-copy compile's outcome: the compiled `modelDef`, or the compile
 * failure, in-band so the main thread reads it as the inline compile's
 * failure (a `MalloyError` keeps its problems). A failure of the job itself
 * (a timeout, a crash) rejects instead.
 */
export interface CompileServedCopyResult {
   type: "compile-served-copy-result";
   requestId: string;
   /** The sender's {@link PACKAGE_LOAD_PROTOCOL_VERSION}. */
   protocolVersion: number;
   /** Set when the copy compiled. A `ModelDef`, wire-typed `unknown`. */
   modelDef?: unknown;
   /** Set when it did not. */
   error?: SerializedError;
   /** Wall-clock ms the compile took in the worker. */
   compileDurationMs: number;
}

// ──────────────────────────────────────────────────────────────────────
// Direction: worker ──▶ main (proxy connection metadata)
// ──────────────────────────────────────────────────────────────────────

export interface ConnectionMetadataRequest {
   type: "connection-metadata";
   requestId: string;
   jobId: string;
   connectionName: string;
   /**
    * Set when the compile named no connection and `connectionName` is the
    * job's default, so the main thread can tell what opened a package's
    * sandbox (package_sandbox_use.ts). Telemetry only.
    */
   defaulted?: true;
}

export interface ConnectionMetadataResponse {
   type: "connection-metadata-response";
   requestId: string;
   ok: true;
   metadata: ConnectionMetadata;
}

// ──────────────────────────────────────────────────────────────────────
// Direction: worker ──▶ main (proxy schema fetches for non-duckdb)
// ──────────────────────────────────────────────────────────────────────

export interface SchemaForTablesRequest {
   type: "schema-for-tables";
   requestId: string;
   /** Job this RPC belongs to (so main routes to the right config). */
   jobId: string;
   connectionName: string;
   tables: Record<string, string>;
   options: {
      refreshTimestamp?: number;
   };
}

export interface SchemaForTablesResponse {
   type: "schema-for-tables-response";
   requestId: string;
   ok: true;
   schemas: Record<string, TableSourceDef>;
   errors: Record<string, string>;
}

export interface SchemaForSqlRequest {
   type: "schema-for-sql";
   requestId: string;
   jobId: string;
   connectionName: string;
   sentence: unknown;
   options: {
      refreshTimestamp?: number;
   };
}

export interface SchemaForSqlResponse {
   type: "schema-for-sql-response";
   requestId: string;
   ok: true;
   structDef?: SQLSourceDef;
   error?: string;
}

// ──────────────────────────────────────────────────────────────────────
// Direction: worker ──▶ main (the build plan's upstream column types)
// ──────────────────────────────────────────────────────────────────────

/**
 * Read the native column types of the tables a build plan's sources read,
 * through the main thread's connections (a worker runs no SQL), refetched
 * under a refreshing load.
 */
export interface UpstreamSchemasRequest {
   type: "upstream-schemas";
   requestId: string;
   jobId: string;
   tables: UpstreamTable[];
   /**
    * The contract capture's read: a table whose read failed and stands on
    * its last reading is omitted, so a capture never records an earlier
    * reading as its baseline. The plan's reads keep the last reading.
    */
   current?: true;
}

export interface UpstreamSchemasResponse {
   type: "upstream-schemas-response";
   requestId: string;
   ok: true;
   readings: UpstreamSchemaReadings;
}

/**
 * Read whether the containers a build plan's database tables are placed in
 * exist, through the main thread's connections (a worker runs no SQL).
 */
export interface TargetContainersRequest {
   type: "target-containers";
   requestId: string;
   jobId: string;
   containers: TargetContainer[];
}

export interface TargetContainersResponse {
   type: "target-containers-response";
   requestId: string;
   ok: true;
   readings: TargetContainerReadings;
}

export interface RpcErrorResponse {
   type: "rpc-error";
   requestId: string;
   ok: false;
   error: SerializedError;
}

// ──────────────────────────────────────────────────────────────────────
// Direction: worker ──▶ main (file read for non-file URLs)
// ──────────────────────────────────────────────────────────────────────

/**
 * Workers read most files directly via `fs`; this RPC delegates non-file URLs
 * to the main thread's URL reader so compile semantics stay identical.
 */
export interface ReadUrlRequest {
   type: "read-url";
   requestId: string;
   jobId: string;
   url: string;
}

export interface ReadUrlResponse {
   type: "read-url-response";
   requestId: string;
   ok: true;
   contents: string;
   invalidationKey?: string | number | null;
}

// ──────────────────────────────────────────────────────────────────────
// Lifecycle
// ──────────────────────────────────────────────────────────────────────

interface ShutdownRequest {
   type: "shutdown";
}

/**
 * Drop these schema-cache entries: another worker refetched them for a
 * refreshing load, so this worker's copies may be stale.
 */
export interface ForgetSchemasMessage {
   type: "forget-schemas";
   keys: string[];
}

interface ReadyMessage {
   type: "ready";
}

// ──────────────────────────────────────────────────────────────────────
// Union types for routing
// ──────────────────────────────────────────────────────────────────────

/**
 * The saves a package's model files need: compiled, encoded and written on the
 * worker, which asks for the inputs that the job lacks ({@link ReadInputsRequest}).
 * What the job, its answer and those inputs hold is between the maker and its
 * caller (compile/saves/), and each checks what it gets. Answered by a
 * {@link MakeSavesResult}, or by a {@link LoadPackageError} when the job failed.
 */
export interface MakeSavesRequest {
   type: "make-saves";
   requestId: string;
   packagePath: string;
   /** With `workflows`, a walk of the package's skills and workflows in its place (package_metadata.ts). */
   job: unknown;
}

/** Read the inputs that a {@link MakeSavesRequest} lacks: a worker runs no SQL. */
export interface ReadInputsRequest {
   type: "read-inputs";
   requestId: string;
   jobId: string;
   missing: unknown;
}

export interface ReadInputsResponse {
   type: "read-inputs-response";
   requestId: string;
   ok: true;
   found: unknown;
}

export interface MakeSavesResult {
   type: "make-saves-result";
   requestId: string;
   /** The sender's {@link PACKAGE_LOAD_PROTOCOL_VERSION}. */
   protocolVersion: number;
   answer: unknown;
}

export type MainToWorkerMessage =
   | LoadPackageRequest
   | CompileServedCopyRequest
   | MakeSavesRequest
   | ConnectionMetadataResponse
   | SchemaForTablesResponse
   | SchemaForSqlResponse
   | UpstreamSchemasResponse
   | TargetContainersResponse
   | ReadUrlResponse
   | ReadInputsResponse
   | RpcErrorResponse
   | ShutdownRequest
   | ForgetSchemasMessage;

export type WorkerToMainMessage =
   | LoadPackageResult
   | CompileServedCopyResult
   | MakeSavesResult
   | LoadPackageError
   | ConnectionMetadataRequest
   | SchemaForTablesRequest
   | SchemaForSqlRequest
   | UpstreamSchemasRequest
   | TargetContainersRequest
   | ReadUrlRequest
   | ReadInputsRequest
   | WorkerLogMessage
   | WorkerPlanFindingsMessage
   | WorkerModelCompiledMessage
   | WorkerUnhandledRejectionMessage
   | ReadyMessage;
