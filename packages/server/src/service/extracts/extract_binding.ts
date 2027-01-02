// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extracts, bound at load: its readers compile to its own
 * physical tables, so never-live is a property of the compiled model, not of
 * each place a query might decline.
 *
 * A package that declares `#(extract) into="credible.orders"` reads
 * `credible` through its own connection object, an {@link
 * ExtractBoundConnection}, never the environment's:
 *
 * - `credible.table('orders')` (any spelling of the managed catalog's
 *   `main.orders`) compiles to the extract's content address in the storage
 *   destination over the same catalog, `<destination>.<schema>.<address>`:
 *   the bound generation's columns once one is bound, a prediction before
 *   (extract_columns.ts). A declared target never resolves to `main`. Each
 *   statement then reads the generation the host's manifest binds,
 *   `<address>__g<generation>` (docs/extracts.md, "Manifest entries"), named
 *   in its place; an address with none bound is never read.
 * - every other `credible` table moves to the destination's name for it, as
 *   the served copy's same-catalog move does (`destinationTablePath`), held
 *   to the managed connection's own scope;
 * - a `.sql()` source's tables move the same way, each in place in its text;
 *   one naming a declared target is refused, since a target is read through
 *   its `.table()`.
 *
 * Its SQL runs on the destination's session, which reads the whole catalog,
 * so each statement it runs is held to what the managed connection reads,
 * plus the tables Publisher writes in the extract schema: every table named
 * in full, in a schema the managed connection may read (each a base table
 * made only of files its storage scope reaches, same_catalog_tables.ts), or
 * a base table of the extract schema (this package's own extracts, and any
 * other read by name), never a declared target's name in `main`. An extract it
 * reads must not have been refused at load (`SOURCE_REFUSED`, its own `extract-*` finding), must have a
 * generation its manifest entry names and the destination holds
 * (`load-table-unbuilt`), and that entry's `dataAsOf` must be within its
 * `freshness.max=` (409 `SOURCE_REFUSED`, `load-table-expired`); none of these is ever answered from
 * anywhere else.
 *
 * Each statement looks the destination up again, so the destination's
 * session pool spreads statements over its members and a destination
 * rebuild's new generation serves the next one. The object is real, not a
 * proxy, and carries the managed connection's identity
 * (`recordExtractBoundConnection`), so every check keyed on a connection's
 * identity holds inside a declaring package. It has its own digest, naming
 * the package and its binding, so the load worker's schema cache never hands
 * one package's answer to another, or a binding's answer to the next.
 *
 * The targets are read from disk ({@link ExtractBinder.scan}) at every
 * compile the load pool runs, a what-if's text included, never once per
 * package, so an edit's targets are the ones its compile binds.
 */

import "../core/native_type_names";
import "../core/annotations/tag_copies";
import { globRe } from "./glob_re";
import {
   describeTurnedAwayByBroker,
   markTurnedAwayAs,
} from "./describe_turned_away";
import {
   type CompileFacts,
   compileFacts,
   compileFactsNow,
   readMetadata,
} from "../model/compile_facts";
import {
   buildPrepared,
   buildSQL,
   declaredBuild,
} from "../governance/build_statement";
import {
   readSqlSchema,
   readTableSchemas,
   withSchemaReads,
} from "../inputs/schema_reader";
import {
   readSince,
   readSqlOn,
   readTablesOn,
} from "../inputs/uncached_schema_read";
import { mkSourceID } from "../core/source_identity";
import { runBounded } from "../materialization/domain/bounded_pool";
import {
   Annotations,
   CacheManager,
   InMemoryModelCache,
   PersistSource,
   Runtime,
   type Connection,
   type FetchSchemaOptions,
   type FieldDef,
   type LookupConnection,
   type MalloyConfig,
   type MalloyQueryData,
   type ModelDef,
   type ModelMaterializer,
   type PersistSQLResults,
   type PooledConnection,
   type PreparedQuery,
   type QueryMaterializer,
   type QueryRecord,
   type QueryRunStats,
   type RunSQLOptions,
   type SQLSchemaRequest,
   type SQLSourceDef,
   type StreamingConnection,
   type TableSourceDef,
} from "@malloydata/malloy";
import { AsyncLocalStorage } from "async_hooks";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../core/event_loop_yield";
import {
   outsideQueryPin,
   pinnedExtractEntries,
   pinnedExtractInstant,
   pinnedManifestUnread,
   pinnedRelations,
} from "./extract_pin";
import { ExtractPlaces, type NamedBuild } from "./extract_places";
import { constants as fsConstants, promises as fsp } from "fs";
import type { FileHandle } from "fs/promises";
import * as nodePath from "path";
import { pathToFileURL } from "url";
import { URL_SCHEME, urlIdentity, urlRefusal } from "./extract_url_identity";
import { errorCodeOf } from "../../error_code";
import { callerVisibleText } from "../../package_relative_text";
import { redactSecrets } from "../../redaction";
import { logger } from "../../logger";
import {
   confinedPackagePath,
   ImportOutsidePackageError,
   errMessage,
   listPackageTree,
   readPackageURL,
} from "../../utils";
import type { components } from "../../api";
import {
   BadRequestError,
   BuildPlanRefreshingError,
   errorKind,
   ExtractCatalogUnreadableError,
   ExtractDeclarationsRefusedError,
   ConnectionNotFoundError,
   extractUnavailable,
   PackageManifestUnavailableError,
   SourceRefusedError,
   StoredTableUnavailableError,
   type ExtractTargetForm,
   type ExtractUnavailableReason,
   isLoadRefusal,
   ModelCompilationError,
   UnconfiguredConnectionError,
} from "../../errors";
import {
   connectionConfigOf,
   extractScopeOf,
   isManagedConnection,
   type HeldConnection,
   managedReadSchemas,
   managedSchemas,
   managedSchemasOf,
   MAIN_ONLY,
   publisherSchemasOf,
   recordExtractBoundConnection,
   type BoundCatalogScope,
   type ReadsOwnSession,
} from "../connections/connection_type";
import { duckDBKillerOf, withheldFatalMessage } from "../../duckdb_fatal";
import { runInternalSQL } from "../duckdb/duckdb_lockdown";
import {
   type BoundReads,
   boundCatalogReads,
   extractReadOutOfScopeMessage,
   isPlainTableName,
   managedCatalogMessage,
   managedTablePathRefusal,
   moveTableReferences,
   ANY_CATALOG,
   renameCatalog,
   type TableMove,
} from "../connections/managed_catalog_scope";
import {
   type DestinationMove,
   destinationTablePath,
} from "../materialization/domain/destination_table_path";
import {
   generationPrefix,
   type PlannedExtract,
} from "../materialization/domain/extract_generation";
import { entryGeneration } from "../materialization/domain/generation";
import {
   freshnessBoundSeconds,
   freshnessWindowSeconds,
} from "../materialization/domain/freshness";
import type { RelationEntry } from "../materialization/domain/binding";
import {
   dateOf,
   extractFreshnessFactsOf,
   generationOf,
   resolveExtracts,
   ServedGenerations,
   type ExtractFreshnessFacts,
   type ExtractManifestEntry,
   type ExtractResolution,
   type ExtractTableFacts,
   type ServedGeneration,
} from "../materialization/domain/extract_resolution";
import {
   extractUnavailableFinding,
   tableExpiredFinding,
} from "../inputs/binding_check";
import { extractKeepsGate } from "../materialization/domain/gate_policy";
import { EXTRACT_GATE_REFUSAL } from "../materialization/domain/gate_refusal";
import {
   decidedAgainst,
   withholds,
   withholdsCopy,
} from "./extract_stored_upstreams";
import {
   watermarkLookback,
   watermarkType,
} from "../materialization/domain/watermark";
import { capabilitiesOf } from "../materialization/domain/dialect";
import { onSameCatalog } from "../materialization/domain/same_catalog_build";
import { destinationSchemaOf } from "../materialization/domain/storage_table_path";
import { managedTablesReadableOn } from "../connections/same_catalog_tables";
import {
   malloyTypePredictor,
   type CompiledExtractQuery,
   type ExtractColumn,
   type ExtractColumnPredictor,
   type PredictedFrom,
   type ExtractNotice,
} from "./extract_columns";
import {
   extractRerooterOf,
   registerExtractRerooter,
   type ExtractRerooter,
} from "./extract_rerooter";
import { connectionIdentityOf } from "./extract_connection_identity";
import { extractColumnShapes } from "../model/ir/extract_query_shape";
import type { GeneratedDescription } from "./storage_rewrite";
import { sourceRootOf, type SourceRoot } from "../model/ir/source_root";
import { identifier, noteSource } from "../core/malloy_text";
import {
   commitNonce,
   readSnapshotTag,
   SNAPSHOT_AUTHOR,
   type CommitTag,
} from "../materialization/domain/extract_snapshots";
import { duckdbString } from "../materialization/domain/duckdb_sql";
import {
   ORIGIN_STATE_CODES,
   loadOutcome,
   originStateVerdict,
} from "./extract_origin_state";
export { areOfConnections } from "./extract_origin_state";
import type { ExtractFindingCode } from "./extract_findings";
import type { ViewTarget } from "./extract_reroot_query";
import { atAddresses, type ExtractQueryTarget } from "./extract_query_checks";
import {
   extractQueryShape,
   type ExtractQueryShape,
} from "./extract_target_shape";
import { extractPhysicalName } from "../address/extract_name";
import { scrubPhysicalNames } from "./extract_name";
import {
   ExtractPlanWaits,
   LateExtracts,
   NotAskedYetError,
} from "./extract_plan_waits";
import { ALL_SILENT_MS, SchemaWaits } from "./extract_schema_waits";
import { renameIdentifiers } from "./extract_rename";
import { settings } from "../../settings";
import { isTransientDatabaseError } from "../../transient_database_errors";
import { ownRefusal } from "../core/own_refusal";
import {
   DEFAULT_DESCRIBE_TIMEOUT_MS,
   DescribeDeadline,
   DescribeTimeoutError,
   LOAD_DESCRIBE_CONCURRENCY,
   WHAT_IF_DESCRIBE_TIMEOUT_MS,
} from "./describe_timeout";
import {
   argumentReadsOf,
   sourceReadsOf,
   viewReadsOf,
} from "../model/ir/extract_view_reads";
import { ColumnReads, inputKey } from "../model/ir/column_reads";
import { sourceColumnReads } from "../address/source_column_reads";
import { tableColumnsOf } from "../inputs/untyped_reads";
import {
   type PreparedQueryView,
   readPreparedQuery,
   readSourceQuery,
} from "../model/ir/prepared_query";
import {
   type LiveMismatch,
   mismatchIn,
   perCallerMismatch,
   perCallerRead,
   storedCopyInvalid,
} from "./extract_live_check";
import { modelDefOf, modelDefOfModel } from "../model/ir/compiled_model";
import {
   EXTRACT_DECLARATIONS_HEADER,
   boundExtractFiles,
   hasSyntaxError,
   declaresExtract,
   sqlAsWritten,
   extractTargetTableOf,
   persistNoteSpans,
   formatExtractFindings,
   unboundExtractMessage,
   rerootMarker,
   scanExtracts,
   type ExtractDeclaration,
   type ExtractFinding,
   type ExtractScan,
   type StorageScanContext,
   type TextEdit,
   type ReRootedView,
   viewsReRooted,
} from "./extract_scan";
import {
   classesMarker,
   EVERY_OUTPUT,
   type CopiedClassesByOutput,
} from "../governance/copied_classes";
import { classesForCopy, type IrQuery } from "../governance/classification";
import {
   attachesToOf,
   publisherRouteOf,
   PUBLISHER_ROUTES,
} from "../core/annotations/annotation_reader";
import { liveCallOf, type LiveCall } from "./extract_result_metadata";
import {
   buildSourceOver,
   type ComparedQuery,
   compileOwnQuery,
   type ExtractOwnQueries,
   failureTextOf,
   ownTextRuntime,
   type OwnQueryCompiled,
   readsOwnTarget,
} from "./own_query";
import { runSQLBounded } from "../core/bounded_sql";
import { quoteIdentifier, sqlString, TablePath } from "../core/quoting";
import {
   canonicalJson,
   digest,
   sha256Hex,
   sha256Stream,
   short,
} from "../address/digest";
import { compileURL, diskFile } from "../core/compile_root";

type ApiConnection = components["schemas"]["Connection"];

/** An extract's declared window and max in seconds, which its expiry is judged by. */
function freshnessSecondsOf(
   declaration: Pick<ExtractDeclaration, "freshnessWindow" | "freshnessMax">,
): { windowSeconds?: number; maxSeconds?: number } {
   const facts = extractFreshnessFacts(declaration, undefined);
   return {
      ...(facts.freshnessWindowSeconds !== undefined
         ? { windowSeconds: facts.freshnessWindowSeconds }
         : {}),
      ...(facts.freshnessMaxSeconds !== undefined
         ? { maxSeconds: facts.freshnessMaxSeconds }
         : {}),
   };
}

/**
 * An extract generation's freshness facts, by the one rule every stored
 * table follows (domain/freshness.ts): its declared window, and the bound
 * its declaration's `freshness.max=` gives, or twice the window when it
 * declares none, aged from the generation's `dataAsOf`. The declaration
 * alone decides them; its manifest entry gives only the `dataAsOf`.
 */
export function extractFreshnessFacts(
   declaration: Pick<ExtractDeclaration, "freshnessWindow" | "freshnessMax">,
   dataAsOf: string | undefined,
): ExtractFreshnessFacts {
   return extractFreshnessFactsOf(
      declaration.freshnessWindow !== undefined
         ? freshnessWindowSeconds(declaration.freshnessWindow)
         : undefined,
      declaration.freshnessMax !== undefined
         ? freshnessWindowSeconds(declaration.freshnessMax)
         : undefined,
      dataAsOf,
   );
}

/** What a package's binding reads of its environment, each call live. */
export interface ExtractEnvironment {
   environmentName: string;
   /** The era of a package folder's own sandbox (`environment/package_sandbox_eras.ts`). Absent, it has one. */
   sandboxEra?(packageFolder: string): string | undefined;
   /** The storage destinations, with their configs. */
   destinations(): readonly ApiConnection[];
   /**
    * The environment's connections, with their configs: a retired
    * `storage=` declaration extracts into the managed DuckLake connection
    * over its destination's catalog. Absent, none is.
    */
   connections?(): readonly ApiConnection[];
   /**
    * Describe an extract's query at its origin (describe_extract.ts).
    * Absent, nothing is described.
    */
   /**
    * The extract entries of the manifest this load will bind, read before
    * it compiles (a version's manifest, or the manifest a reload's package
    * has bound). Until the package's own bound entries are set, a generated
    * extract's origin-state finding is weighed against them, so a restart
    * keeps serving a generation bound at its address as a running server
    * does.
    */
   entriesAtLoad?: Promise<readonly ExtractManifestEntry[]>;
   /**
    * The columns that a query carries unchanged (`materialization/reads/access_terms.ts`).
    * Given, as {@link snapshotsChangingTables} is. Absent, no warning tells what an access
    * rule over an extract compares.
    */
   columnsCarried?(view: PreparedQueryView): PlannedExtract["carries"];
   /**
    * The schema a published version's input contract holds for a reader's
    * read of an extract's target (docs/inputs.md, §5, F-58), by connection
    * and the target's qualified path. A target whose origin cannot be
    * described now answers its readers' compile with it, so a definition
    * naming one of its columns still compiles and only its readers are
    * refused (`SOURCE_REFUSED`, its own `extract-*` finding), while the rest of the file serves. Absent,
    * or undefined for a target, the readers' compile fails as before.
    */
   contractSchemaOf?(
      connectionName: string,
      qualified: string,
   ): TableSourceDef | undefined;
   /**
    * What the last check of a version's extracts found, by address
    * ({@link OriginCheck}). Given, this is a load of a version accepted
    * before: it describes no origin, and starts from these.
    */
   lastOriginFindings?: Readonly<Record<string, readonly ExtractRefusal[]>>;
   /**
    * The extracts the copy this load replaces found to differ from their live
    * query, by {@link textKey}: still so where this one cannot compare them.
    */
   differed?: ReadonlyMap<string, ExtractRefusal>;
   /**
    * A connection as a version's own text compiles on it: a table or
    * `.sql()` its input contract holds is answered from the contract, so
    * compiling an extract's query asks its origin nothing the contract
    * says. Absent for a package with no contract.
    */
   answered?(connection: Connection): Connection;
   /**
    * In place of connection `name` where a compile reads the contract alone: its dialect,
    * as the contract says it, and its settings. Undefined where the contract does not say.
    */
   standIn?(name: string): Connection | undefined;
   /** The capture of what this version reads, while one runs: of its extracts' own queries too. */
   capture?: {
      /** `connection`, a bound one too, its schema reads taken into the capture. */
      answered(connection: Connection): Connection;
      /** A model that an extract's query was compiled in. */
      compiled(model: ModelDef): void;
      /** What `read` answers. What it could not read is said of no target that is being read. */
      ofNoTarget<T>(read: () => T): T;
   };
   describe?(
      origin: Connection,
      query: { sql: string; columns: ReturnType<typeof extractColumnShapes> },
      options: {
         file?: string;
         target?:
            | { queryName: string }
            | { sourceName: string; viewName: string }
            | { sourceName: string };
         exactCompare?: readonly string[];
         /** The most the describe waits on its origin, in milliseconds. */
         timeoutMs?: number;
      },
   ): Promise<GeneratedDescription>;
   /**
    * Its connections are looked up to read tables of the databases, never for a compile
    * of the package. Where each extract goes is worked out, and no query of one is
    * compiled: one that would be refused by itself is not.
    */
   placesOnly?: true;
   /**
    * A job is given the extracts to compare with their live queries, and nothing is
    * built or read over a scan that waits for it. An extract that has no columns for
    * its readers is compared at once: refused alone, its file compiles.
    */
   comparedLater?: true;
   /** What was found of the version's extracts before, by {@link comparedId}. */
   compared?: ReadonlyMap<string, { mismatch?: LiveMismatch }>;
   /** The current generation of destination connections. */
   destinationConfig(): MalloyConfig;
   /**
    * The destinations whose settings `config`, a generation of them, opens
    * its sessions with. Absent, where a build is counts for nothing.
    */
   destinationsOf?(config: MalloyConfig): readonly ApiConnection[];
   /** Where the builds that version `versionId` of the package bound are. */
   placesOf?(packageName: string, versionId: string | undefined): ExtractPlaces;
   /** The environment's root, which an identity names local paths relative to. */
   root?: string;
   /**
    * Each snapshot of DuckLake catalog `catalog` that changed each of
    * `tables` in `schema`, by table, read through `run` in one scan
    * (materialization's `snapshotsChangingTables`, the one the build
    * confirms a generation by): a table with no live table absent, and a
    * throw when the catalog's metadata cannot be read. Given, not imported,
    * since the materialization module imports this one.
    */
   snapshotsChangingTables(
      run: (sql: string) => Promise<Record<string, unknown>[]>,
      catalog: string,
      metadataSchema: string | undefined,
      schema: string,
      tables: readonly string[],
   ): Promise<Map<string, number[]>>;
}

/** The package a binder binds. */
interface ExtractPackage {
   packageName: string;
   packagePath: string;
}

/** The target a declaration's `into=` names, as its findings carry it. */
function intoOf(d: Pick<ExtractDeclaration, "connection" | "target">): {
   connection: string;
   table: string;
} {
   return { connection: d.connection, table: d.target };
}

/** A declaration that cannot be bound fails the load, with every finding. */
export class ExtractDeclarationError extends ExtractDeclarationsRefusedError {
   constructor(findings: Parameters<typeof formatExtractFindings>[0]) {
      super(
         redactSecrets(
            `${EXTRACT_DECLARATIONS_HEADER}\n${formatExtractFindings(findings)}`,
            "operator",
         ),
         findings.map((f) => ({
            code: f.code,
            modelPath: f.modelPath,
            ...(f.line !== undefined ? { line: f.line + 1 } : {}),
            message: redactSecrets(f.message, "operator"),
            ...(f.connection !== undefined ? { connection: f.connection } : {}),
            ...(f.into !== undefined ? { into: f.into } : {}),
            ...(f.detail !== undefined
               ? { detail: redactSecrets(f.detail, "operator") }
               : {}),
         })),
      );
   }
}

/** The origin-state codes of an origin that could not be described. */
const UNDESCRIBED_CODES: ReadonlySet<string> = new Set([
   "extract-origin-unreachable",
   "extract-origin-incompatible",
]);

/** A refusal of one extract at load: its finding's code, message and, when known, why. */
interface ExtractRefusal {
   code: string;
   message: string;
   why?: string;
   /** Every refusal of its kind, itself first: a column each. */
   findings?: ExtractRefusal[];
   /** For an operator: what the message leaves out, in full. */
   detail?: string;
   /** Who can repair it, for the 409 of its readers, where that is known. */
   fixedBy?: components["schemas"]["LoadFinding"]["fixedBy"];
   /** The finding's fixes, when it offers an edit. */
   fix?: components["schemas"]["ExtractFix"][];
   /** See `PlannedExtract.refusal`. */
   undecided?: "build" | "read";
}

/** How the bound copies of one extract are judged by their columns. */
interface CopyCheck {
   /** What a copy with the columns of `schema` is found to be, when it is not as the version expects. */
   judge(schema: TableSourceDef): ExtractRefusal | undefined;
   /** Whether one found so refuses each reader, or is only reported. */
   refuses: boolean;
}

/** Where the rows of one generation are read: increments share a table, each at its own snapshot. */
type CopyRead = Pick<ServedGeneration, "table" | "snapshot">;

const copyKey = ({ table, snapshot }: CopyRead): string =>
   `${table}:${snapshot}`;

/** Whether `d` builds in increments bounded by a string column. */
function hasStringWatermark(
   d: ExtractDeclaration,
   columns: readonly { name: string; type: string }[],
): boolean {
   const watermark = d.incrementalBuild?.watermark.toLowerCase();
   return columns.some(
      (c) => c.type === "string" && c.name.toLowerCase() === watermark,
   );
}

/** Why nothing in the managed database `name` can answer, as a query's caller is told. */
function unreadableCatalog(name: string): string {
   return `the catalog of the managed database '${name}' could not be read`;
}

/**
 * `error`, of opening the managed database `name` or of reading its catalog
 * for a query, as the query answers it: an error with an answer of its own (a
 * connection that is being replaced, say) keeps it, and any other is a 503 to
 * retry. A lookup attaches a catalog that is not attached yet, so a database
 * that is down fails the lookup too. The log has the error's own text.
 */
function asUnreadableCatalog(error: unknown, name: string): unknown {
   if (errorKind(error) !== "unknown" || duckDBKillerOf(error)) return error;
   return new ExtractCatalogUnreadableError(
      `This cannot be read now: ${unreadableCatalog(name)}. Retry shortly`,
      { cause: error },
   );
}

/** What describing each of a package's extracts at its origin found ({@link ExtractBinder.describeOrigins}). */
export interface OriginCheck {
   /** By address; empty for one whose describe found nothing. */
   findings: ReadonlyMap<string, readonly ExtractRefusal[]>;
}

/** The dialects whose describe can start a warehouse that is stopped. */
const DESCRIBE_STARTS_WAREHOUSE: ReadonlySet<string> = new Set([
   "snowflake",
   "databricks",
]);

/** Whether `findings` say only that the origin was not read: that describe did not finish. */
function originUnread(findings: readonly ExtractRefusal[]): boolean {
   return findings[0]?.code === "extract-origin-unreachable";
}

/**
 * An incremental declaration as a build plan carries it: `lookback=` as
 * seconds when it is a duration, otherwise as the number it is (which one
 * fits the watermark's type is checked at load, {@link incrementalRefusal}).
 */
function plannedIncremental(
   inc: NonNullable<ExtractDeclaration["incrementalBuild"]>,
   columns: PlannedExtract["columns"],
): NonNullable<PlannedExtract["incremental"]> {
   const seconds =
      inc.lookback !== undefined
         ? freshnessWindowSeconds(inc.lookback)
         : undefined;
   // Each key as the column is really named, by the load check's rule
   // (case-blind): the build quotes it.
   const real = (name: string) =>
      columns.find((c) => c.name.toLowerCase() === name.toLowerCase())?.name ??
      name;
   return {
      watermark: real(inc.watermark),
      ...(inc.mergeKey !== undefined ? { mergeKey: real(inc.mergeKey) } : {}),
      ...(seconds !== undefined ? { lookbackSeconds: seconds } : {}),
      ...(inc.lookback !== undefined && seconds === undefined
         ? { lookbackNumber: inc.lookback }
         : {}),
   };
}

/**
 * A query's output fields as a plan's columns: each one's Malloy type, and
 * its origin's own type when Malloy has none for it (`sql native`).
 */
function fieldColumns(
   fields: readonly CompiledExtractQuery["fields"][number][],
): PlannedExtract["columns"] {
   return fields.flatMap((f) => {
      if (!("name" in f) || typeof f.name !== "string") return [];
      const raw = (f as { rawType?: unknown }).rawType;
      const element = (f as { elementTypeDef?: { type?: unknown } })
         .elementTypeDef?.type;
      return [
         {
            name: f.name,
            type: String(f.type),
            ...(typeof raw === "string"
               ? { originType: raw.toLowerCase() }
               : {}),
            ...(f.type === "array" && typeof element === "string"
               ? { elementType: element }
               : {}),
         },
      ];
   });
}

/** How a finding names its target: a query by name, a view as `s.v`. */
/**
 * `d`'s target in its declaration's form, as a refusal's body names it
 * (`ExtractUnavailableDetails`): a named query, a view of a source, or a
 * query-shaped source, and its file.
 */
function extractTargetForm(d: ExtractDeclaration): ExtractTargetForm {
   if (d.targetKind === "view" && d.sourceName && d.viewName) {
      return {
         sourceName: d.sourceName,
         viewName: d.viewName,
         modelPath: d.modelPath,
      };
   }
   if (d.targetKind === "source" && d.sourceName) {
      return { sourceName: d.sourceName, modelPath: d.modelPath };
   }
   return { queryName: d.queryName, modelPath: d.modelPath };
}

function targetLabel(d: ExtractDeclaration): string {
   return d.targetKind === "view" && d.sourceName && d.viewName
      ? `${d.sourceName}.${d.viewName}`
      : d.queryName;
}

/**
 * Why an incremental extract is refused at load, from its output columns
 * and its origin's dialect (docs/extracts.md, "Incremental extracts"): a
 * `watermark=` or `merge_key=` that is not an output column
 * (`extract-key-not-output`), or a watermark the build cannot bound exactly
 * (`extract-watermark-unsupported`: its type, a `lookback=` that does not
 * fit it, or a naive timestamp on a dialect whose zone is not pinned).
 */
export function incrementalRefusal(
   d: ExtractDeclaration,
   columns: readonly { name: string; type: string; originType?: string }[],
   originConnection: string,
   originDialect: string | undefined,
   /** A Postgres origin's server_encoding, read for a string watermark. */
   originEncoding?: string,
): ExtractRefusal | undefined {
   const inc = d.incrementalBuild;
   if (!inc) return undefined;
   const q = targetLabel(d);
   const byName = new Map(columns.map((c) => [c.name.toLowerCase(), c]));
   for (const [key, column] of [
      ["watermark", inc.watermark],
      ["merge_key", inc.mergeKey],
   ] as const) {
      if (column === undefined || byName.has(column.toLowerCase())) continue;
      return {
         code: "extract-key-not-output",
         message: `${q}'s ${key}="${column}" is not an output column of ${q}: an incremental extract reads its watermark and merge key on its stored copy, which holds only ${q}'s output columns. Name one of them, or add ${column} to ${q}'s output`,
         why: "each delta is found and merged on the stored copy, so its keys must be columns the copy holds",
         fix: [],
      };
   }
   const watermark = byName.get(inc.watermark.toLowerCase())!;
   const exact = d.exactCompare.some(
      (c) => c.toLowerCase() === inc.watermark.toLowerCase(),
   );
   const kind = watermarkType(watermark.type, watermark.originType);
   const why =
      "each delta starts at a bound read from the stored copy and written into the origin's SQL, so the watermark must render exactly and order alike at the origin and in the copy";
   const read = watermarkLookback(kind, exact, inc.lookback);
   if ("problem" in read && read.problem === "type") {
      const stringFix = watermark.type === "string" && !exact;
      return {
         code: "extract-watermark-unsupported",
         message: `${q}'s watermark="${inc.watermark}" is ${watermark.originType ?? watermark.type} on ${originConnection}, which an incremental extract cannot bound exactly: a watermark is a date, a timestamp, a timestamptz, a number, or a string declared #(column) compare="exact"`,
         why,
         fix: stringFix
            ? [
                 {
                    requiresConfirmation: true,
                    edits: [
                       {
                          kind: "set_column_compare",
                          ...(d.targetKind === "view"
                             ? {
                                  sourceName: d.sourceName,
                                  viewName: d.viewName,
                               }
                             : d.targetKind === "source"
                               ? { sourceName: d.sourceName }
                               : { queryName: d.queryName }),
                          column: watermark.name,
                          value: "exact",
                       },
                    ],
                 },
              ]
            : [],
      };
   }
   if ("problem" in read) {
      return {
         code: "extract-watermark-unsupported",
         message: `${q}'s lookback="${inc.lookback}" does not fit its ${watermark.type} watermark="${inc.watermark}": a date, timestamp or timestamptz watermark takes a duration, a number one a number, and a string one none`,
         why,
         fix: [],
      };
   }
   if (
      kind === "timestamp" &&
      originDialect !== undefined &&
      !capabilitiesOf(originDialect).naiveWatermarkExact
   ) {
      return {
         code: "extract-watermark-unsupported",
         message: `${q}'s watermark="${inc.watermark}" is a timestamp without a time zone on ${originConnection}, whose session time zone Publisher cannot pin to UTC, so its bound cannot be read exactly`,
         why,
         fix: [],
      };
   }
   if (
      kind === "string" &&
      originDialect !== undefined &&
      !capabilitiesOf(originDialect).bytewiseStringCompare
   ) {
      return {
         code: "extract-watermark-unsupported",
         message: `${q}'s watermark="${inc.watermark}" is a string on ${originConnection}, whose comparison Publisher cannot make bytewise, so its bound would not select the rows its bytewise copy replaces`,
         why,
         fix: [],
      };
   }
   if (
      kind === "string" &&
      originEncoding !== undefined &&
      originEncoding.toUpperCase() !== "UTF8"
   ) {
      return {
         code: "extract-watermark-unsupported",
         message: `${q}'s watermark="${inc.watermark}" is a string on ${originConnection}, whose server_encoding is ${originEncoding}, not UTF8, so COLLATE "C" does not order it as its copy's code points do and its bound would not select the rows its bytewise copy replaces`,
         why,
         fix: [],
      };
   }
   return undefined;
}

type ReadsFrom = NonNullable<PlannedExtract["readsFrom"]>;

/** The identity of connection `name`, or null when it has none. */
function identityOrNull(
   name: string,
   config: ApiConnection | undefined,
): string | null {
   const found = connectionIdentityOf(name, config);
   return "identity" in found ? found.identity : null;
}

/** One target as a binding resolves it. */
interface BoundTarget {
   declaration: ExtractDeclaration;
   /** `<connection>.<name>`, as `into=` names it. */
   declared: string;
   /**
    * Why it has no address: it reads a table not named in full, or a
    * connection that did not resolve or has no dataset identity
    * (extract_connection_identity.ts). It is refused, and its readers fail
    * `SOURCE_REFUSED` (its own `extract-*` finding), rather than bind to a name that could move.
    */
   unaddressable?: ExtractRefusal;
   /** Its content address, lower case: what its readers compile to. */
   address: string;
   /**
    * A finding of the origin's state its address outlived (an origin that
    * could not be reached at this compile, whose address is the one it last
    * had here): it serves a bound generation, warned, or is refused.
    */
   originState?: ExtractRefusal;
   /** `<destination>.<schema>.<address>`. */
   qualified: string;
   /**
    * The package-file patterns its address hashed, as written: what its
    * build checks it read as the load did ({@link ExtractBinder.packageFilesChanged}).
    */
   packageFiles?: string[];
   /** What each connection its query reads led to ({@link ExtractBinder.connectionChanged}). */
   readsFrom: ReadsFrom;
}

/** What a statement may read of one target now (`ExtractResolution`). */
type TargetState = ExtractResolution<ExtractRefusal>;

/**
 * The relation-map entry an extract's resolution delivers: its generation
 * at its snapshot, or refused (not built, refused, or unreadable).
 */
function relationEntryOf(state: TargetState): RelationEntry {
   if (state.state === "bound" && state.expired) {
      return { kind: "refused", code: "load-table-expired" };
   }
   return state.state === "bound"
      ? {
           kind: "table@snapshot",
           table: state.served.table,
           snapshot: state.served.snapshot,
        }
      : {
           kind: "refused",
           code: state.state === "refused" ? state.refusal.code : state.state,
        };
}

/** How many generation tables a bound connection remembers the changing snapshots of. */
const KNOWN_CHANGING_TABLES = 256;

/** The destination a managed connection's extracts are built in. */
interface ExtractDestination {
   name: string;
   schema: string;
   /** The catalog's configured metadata schema, where its tables are found. */
   metadataSchema?: string;
}

/**
 * The destination over the same catalog as managed connection `name`
 * (`onSameCatalog`): one of that name first, else the first by name.
 */
function destinationFor(
   name: string,
   managed: ApiConnection | undefined,
   destinations: readonly ApiConnection[],
): ExtractDestination | undefined {
   const same = onSameCatalog(
      managed,
      destinations.filter((d) => !!d.name),
   ).sort((a, b) =>
      a.name === name
         ? -1
         : b.name === name
           ? 1
           : (a.name ?? "") < (b.name ?? "")
             ? -1
             : 1,
   );
   const chosen = same[0];
   return chosen?.name
      ? {
           name: chosen.name,
           schema: destinationSchemaOf(chosen),
           metadataSchema:
              chosen.ducklakeConnection?.catalog?.metadataSchema || undefined,
        }
      : undefined;
}

/**
 * {@link destinationFor}, unless extracts would be built in a schema that the managed
 * connection's own config has it read (its `main`, the default destination schema, or a
 * readable schema): they would share it with the database's own tables, whose names a
 * target's would shadow. The schema destinations write into, which it reads besides, is
 * theirs alone.
 */
function usableDestination(
   name: string,
   config: ApiConnection | undefined,
   destinations: readonly ApiConnection[],
): ExtractDestination | undefined {
   const candidate = destinationFor(name, config, destinations);
   return candidate &&
      !managedSchemas(config?.ducklakeConnection?.readableSchemas).has(
         candidate.schema.toLowerCase(),
      )
      ? candidate
      : undefined;
}

/** `schemas`, lower case, without those that Publisher writes: `publishers` and the destination's. */
function readableBeside(
   destination: ExtractDestination | undefined,
   schemas: Iterable<string>,
   publishers: Iterable<string>,
): ReadonlySet<string> {
   const written = new Set(
      [...publishers, destination?.schema ?? ""].map((s) => s.toLowerCase()),
   );
   return new Set(
      [...schemas].map((s) => s.toLowerCase()).filter((s) => !written.has(s)),
   );
}

/** One extract generation a query read, as the path report names it (`QueryPathExtract`). */
export type ExtractRead = components["schemas"]["QueryPathExtract"];

/** The extract generations the statements of the current query read. */
const extractReads = new AsyncLocalStorage<ExtractRead[]>();

/** Whether the current query's statements have read an extract generation yet. */
export function readExtractSoFar(): boolean {
   return (extractReads.getStore()?.length ?? 0) > 0;
}

/**
 * Run `fn` (a query's run), recording each extract generation its
 * statements read: each once, by target and generation.
 */
export async function recordingExtractReads<T>(
   fn: () => Promise<T>,
): Promise<{ value: T; reads: ExtractRead[] }> {
   const reads: ExtractRead[] = [];
   const value = await extractReads.run(reads, fn);
   const seen = new Set<string>();
   return {
      value,
      reads: reads.filter((r) => {
         const key = `${r.target}\u0000${r.generation}`;
         if (seen.has(key)) return false;
         seen.add(key);
         return true;
      }),
   };
}

/**
 * The one column a refused extract's readers compile against when its query
 * cannot be described: they compile, and fail `SOURCE_REFUSED` (their extract's own
 * `extract-*` finding) when run.
 */
export const REFUSED_STAND_IN_COLUMN = "extract_refused";

/** The extract tables whose predictions the current compile is inside. */
const predictingNow = new AsyncLocalStorage<ReadonlySet<string>>();

/**
 * The parts a `.table()` path must name on a connection of `type`, and the
 * name of those it may leave out otherwise: a default schema, project or
 * database resolves through the session, which an extract's name does not
 * cover.
 */
function partsRequired(type: string | undefined): {
   parts: number;
   part: string;
   prefixes: string[];
} {
   switch (type) {
      case "bigquery":
         return {
            parts: 3,
            part: "project",
            prefixes: ["<project>", "<dataset>"],
         };
      // SQL Server's `dbo` is never assumed.
      case "snowflake":
      case "sqlserver":
         return {
            parts: 3,
            part: "database and schema",
            prefixes: ["<database>", "<schema>"],
         };
      case "trino":
      case "databricks":
         return {
            parts: 3,
            part: "catalog and schema",
            prefixes: ["<catalog>", "<schema>"],
         };
      default:
         return { parts: 2, part: "schema", prefixes: ["<schema>"] };
   }
}

/**
 * Why `queryName`'s `<connection>.table('<path>')` does not name its table in
 * full for its connection's dialect (an `extract-table-unqualified` refusal's
 * message), or undefined when it does. A file names itself only by URL or
 * absolute path.
 */
export function unqualifiedRead(
   queryName: string,
   connection: string,
   path: string | undefined,
   type: string | undefined,
   packageRoot: string,
): ExtractRefusal | { file: string } | { url: string } | undefined {
   if (type === "mysql") return mysqlUnqualified(queryName, connection, path);
   // A Snowflake, Databricks or Trino table is never a file or a URL, and
   // its parts are split by its identifier rules: `"my.db".orders` names two
   // parts on Snowflake, not three, `` `my.cat`.s.t `` three on Databricks,
   // and a quoted part may hold a `/`.
   const snowflake = type === "snowflake";
   const tableOnly = snowflake || type === "databricks" || type === "trino";
   const outside = (): ExtractRefusal => ({
      code: "extract-file-outside-package",
      message: `${queryName} reads the file ${path} on ${connection}, outside the package: an extract reads a file by a path inside the package or by a URL`,
   });
   // A `file://` URL is an absolute path; any other URL names its file by
   // itself (extract_url_identity.ts).
   if (!tableOnly && path !== undefined && /^file:\/\//i.test(path)) {
      return outside();
   }
   if (!tableOnly && path !== undefined && URL_SCHEME.test(path)) {
      return { url: path };
   }
   // An absolute local path is the server's, never the package's: the same
   // path can hold other data on another server, or tomorrow.
   if (
      !tableOnly &&
      path !== undefined &&
      /^(?:\/|~|[A-Za-z]:[\\/])/.test(path)
   ) {
      return outside();
   }
   if (
      !tableOnly &&
      path !== undefined &&
      (/[/\\*?]/.test(path) ||
         /\.(?:csv|tsv|parquet|json|jsonl|ndjson|xlsx|txt|gz|zst)$/i.test(path))
   ) {
      // A file inside the package is named by its package-relative path
      // and its content (packageFilesIdentity).
      const resolved = nodePath.resolve(packageRoot, path);
      const relative = nodePath.relative(packageRoot, resolved);
      if (relative.startsWith("..") || nodePath.isAbsolute(relative)) {
         return outside();
      }
      return { file: relative.replace(/\\/g, "/") };
   }
   const { parts, part, prefixes } = partsRequired(type);
   // A Snowflake path that is not a well-formed name names no table: it is
   // refused as such (an empty part, a character a bare name cannot hold),
   // never split on its dots. A malformed Databricks or Trino path names no part.
   const named =
      path === undefined
         ? []
         : snowflake
           ? TablePath.catalogParse(path, "snowflake")
           : type === "databricks" || type === "trino" || type === "sqlserver"
             ? (TablePath.catalogParse(path, type)?.map((p) => p.value) ?? [])
             : path.split(".");
   if (named === undefined) {
      return {
         code: "extract-table-unqualified",
         message: `${queryName} reads ${path} on ${connection}, which is not a Snowflake table name: name it as database.schema.table, double-quoting any part that is not a bare name of letters, digits, _ and $, as ${connection}.table('"DATABASE"."SCHEMA"."TABLE"')`,
      };
   }
   // A four-part SQL Server name reads through a linked server, another
   // server the connection's identity does not cover.
   if (type === "sqlserver" && named.length > parts) {
      return {
         code: "extract-table-unqualified",
         message: `${queryName} reads ${path} on ${connection} through the linked server ${named[0]}: an extract's table name hashes the dataset ${connection} reaches, which does not cover another server, so read the table through a connection to that server, as <connection>.table('${named.slice(1).join(".")}')`,
      };
   }
   // Trino names a table in at most three parts: a fourth is a dot that
   // belongs in a quoted name.
   if (type === "trino" && named.length > parts) {
      return {
         code: "extract-table-unqualified",
         message: `${queryName} reads ${path} on ${connection}, a name of ${named.length} parts: a Trino table is named catalog.schema.table, so quote a part that holds a dot, as ${connection}.table('${named.slice(0, parts - 1).join(".")}."${named.slice(parts - 1).join(".")}"')`,
      };
   }
   if (path !== undefined && named.length >= parts) return undefined;
   const shown = path ?? "<table>";
   const qualified = [
      ...prefixes.slice(0, Math.max(0, parts - Math.max(1, named.length))),
      shown,
   ].join(".");
   return {
      code: "extract-table-unqualified",
      message: `${queryName} reads ${shown} on ${connection} without naming its ${part}: an extract's table name hashes the dataset ${connection} reaches, never a default schema or search path, so name the table in full, as ${connection}.table('${qualified}')`,
   };
}

/** A bare MySQL identifier: letters, digits, `_` and `$`, not all digits. */
const MYSQL_BARE = /^[A-Za-z0-9_$]*[A-Za-z_$][A-Za-z0-9_$]*$/;

/**
 * `path`'s parts when each is a bare MySQL identifier, which may begin with a
 * digit (`sales.2024orders`), unlike the strict reader's; else undefined.
 */
function mysqlBareParts(path: string): string[] | undefined {
   const parts = path.split(".").map((p) => p.trim());
   return parts.every((p) => MYSQL_BARE.test(p)) ? parts : undefined;
}

/**
 * {@link unqualifiedRead} on MySQL, which reads no file: a path names its
 * database when it is `<database>.<table>`, each part a bare identifier or
 * backticked (`` `my.db`.orders `` names two parts). A path that does not
 * read as such a name names no database.
 */
function mysqlUnqualified(
   queryName: string,
   connection: string,
   path: string | undefined,
): ExtractRefusal | undefined {
   const named =
      path === undefined
         ? undefined
         : (TablePath.parts(path, "mysql", { strict: true }) ??
           mysqlBareParts(path));
   if (named !== undefined && named.length >= 2) return undefined;
   const shown = path ?? "<table>";
   return {
      code: "extract-table-unqualified",
      message: `${queryName} reads ${shown} on ${connection} without naming its database: an extract's table name hashes the dataset ${connection} reaches, never a default schema or search path, so name the table in full, as ${connection}.table('<database>.${shown}')`,
   };
}

/** The `why` of `extract-origin-unsupported` for a DuckLake read outside a chain. */
const DUCKLAKE_UNCHAINED =
   "a DuckLake table that is not another extract's target has no generation a build reads it at, so its copy could change with no change to its table name";

/** `d` with each URL `urls` maps written in its normalized form. */
function withUrlsNormalized(
   d: ExtractDeclaration,
   urls: ReadonlyMap<string, string>,
): ExtractDeclaration {
   if (urls.size === 0) return d;
   const normalized = (text: string) => {
      let out = text;
      for (const [raw, url] of urls) out = out.split(raw).join(url);
      return out;
   };
   return {
      ...d,
      queryText: normalized(d.queryText),
      ancestors: d.ancestors.map((a) => ({ ...a, text: normalized(a.text) })),
   };
}

/** The largest package file an extract names by content: hashed at load. */
const PACKAGE_FILE_HASH_CAP = 4 * 1024 ** 3;

/** The most files one declaration's package-file patterns may match. */
export const PACKAGE_FILE_COUNT_CAP = 10_000;

/** How many file hashes the process keeps, least recently used dropped first. */
const FILE_HASH_CACHE_SIZE = 4096;

/** Package files' content hashes, by their identity on disk; least recently used first. */
const fileHashes = new Map<string, Promise<string>>();

/**
 * The sha256 of the file open on `handle` (whose `stats` are its fstat),
 * streamed; cached by real path, inode, change and modification times and
 * size, so a file replaced or edited in place is read again.
 */
function hashOf(
   real: string,
   handle: FileHandle,
   stats: { ino: number; ctimeMs: number; mtimeMs: number; size: number },
): Promise<string> {
   const key = [real, stats.ino, stats.ctimeMs, stats.mtimeMs, stats.size].join(
      "\u0000",
   );
   let found = fileHashes.get(key);
   if (found) {
      // Most recently used last.
      fileHashes.delete(key);
      fileHashes.set(key, found);
      return found;
   }
   found = (async () => {
      const hash = sha256Stream();
      const buffer = Buffer.alloc(1 << 20);
      let position = 0;
      for (;;) {
         const { bytesRead } = await handle.read(
            buffer,
            0,
            buffer.length,
            position,
         );
         if (bytesRead === 0) break;
         hash.update(buffer.subarray(0, bytesRead));
         position += bytesRead;
      }
      return hash.hex();
   })();
   fileHashes.set(key, found);
   found.catch(() => fileHashes.delete(key));
   while (fileHashes.size > FILE_HASH_CACHE_SIZE) {
      fileHashes.delete(fileHashes.keys().next().value!);
   }
   return found;
}

/**
 * The identity of the package files `relative` matches: each file's
 * package-relative path, size and sha256, sorted; or why one cannot be
 * named. Each file is opened once (never blocking, so a FIFO is not waited
 * on) and judged by the descriptor's own fstat: a regular file whose real
 * path is inside the package, or refused (a link out of it, a FIFO, a
 * device). A pattern that matches no file is `missing`. The files one pattern matches may number at most
 * {@link PACKAGE_FILE_COUNT_CAP} and total at most
 * {@link PACKAGE_FILE_HASH_CAP} bytes.
 */
export async function packageFilesIdentity(
   root: string,
   relative: string,
): Promise<{ identity: string } | { refused: string } | { missing: true }> {
   const pattern = globRe(relative);
   const files = (await listPackageTree(root))
      .map((f) => nodePath.relative(root, f).replace(/\\/g, "/"))
      .filter((f) => pattern.test(f))
      .sort();
   if (files.length === 0) return { missing: true };
   if (files.length > PACKAGE_FILE_COUNT_CAP) {
      return {
         refused: `${relative} matches ${files.length} files, more than the ${PACKAGE_FILE_COUNT_CAP} an extract names by their content at load`,
      };
   }
   const out: [string, number, string][] = [];
   let total = 0;
   for (const file of files) {
      let real: string;
      try {
         real = await confinedPackagePath(
            root,
            pathToFileURL(nodePath.join(root, file)),
         );
      } catch (error) {
         if (error instanceof ImportOutsidePackageError) {
            return { refused: `${file} leads out of the package` };
         }
         throw error;
      }
      const handle = await fsp.open(
         real,
         fsConstants.O_RDONLY | fsConstants.O_NONBLOCK,
      );
      try {
         const stats = await handle.stat();
         if (!stats.isFile()) {
            return { refused: `${file} is not a regular file` };
         }
         total += stats.size;
         if (total > PACKAGE_FILE_HASH_CAP) {
            return {
               refused: `${relative} matches more than ${PACKAGE_FILE_HASH_CAP} bytes, the most an extract names by their content at load`,
            };
         }
         out.push([file, stats.size, await hashOf(real, handle, stats)]);
      } finally {
         await handle.close();
      }
   }
   return { identity: JSON.stringify(out) };
}

/** Whether `error` is the filesystem's (an errno code such as ENOENT, EACCES or EIO). */
function isFsError(error: unknown): boolean {
   const code = (error as NodeJS.ErrnoException | undefined)?.code;
   return typeof code === "string" && /^E[A-Z0-9]+$/.test(code);
}

/** A DuckDB string literal. */
const literal = (value: string) => sqlString(value, "duckdb");

/** `extract-into-invalid`'s message, after `#(extract) on <q>: `. */
const INTO_INVALID =
   'into= must name a managed database\'s connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"';

/** `extract-origin-unconfigured`'s message for `q`, which reads connection `c`. */
function originUnconfigured(q: string, c: string): string {
   return `${q} reads ${c}, which is not a connection this environment configures: configure ${c}, or read the extract's origin through one that is`;
}

/**
 * `extract-destination-unconfigured`'s message for `<connection>.<name>`
 * `declared`, whose connection the environment does not have (yet).
 */
function destinationUnknown(declared: string, connection: string): string {
   return `${declared}: ${connection} is not a connection this environment configures (it may still be being created): configure the managed database ${connection}, or name one this environment has in into=`;
}

/** `extract-destination-unconfigured`'s message for `<connection>.<name>` `declared`. */
function destinationUnconfigured(declared: string, connection: string): string {
   return `${declared}: no storage destination builds extracts for ${connection}: configure one over its catalog whose destinationSchema is not main or a schema ${connection} reads`;
}

/** The settings of destination `name` that `config` opens its sessions with. */
const settingsIn = (
   env: ExtractEnvironment,
   config: MalloyConfig,
   name: string,
): ApiConnection | undefined =>
   env
      .destinationsOf?.(config)
      .find((d) => d.name?.toLowerCase() === name.toLowerCase());

/** The build `entry` names, when it names one in full. */
function namedBuildOf(entry: ExtractManifestEntry): NamedBuild | undefined {
   const { address, snapshot } = entry.extract ?? {};
   const { generation } = entry;
   return address !== undefined &&
      snapshot !== undefined &&
      generation !== undefined
      ? { address, generation, snapshot }
      : undefined;
}

/** What a statement was admitted on: the snapshot it was checked at, and what it reads. */
interface Admission {
   snapshot: string;
   reads: BoundReads;
}

/**
 * A package's view of one managed connection with its extracts bound: a real
 * connection, carrying the managed connection's identity. Its statements run
 * on the destination's session after {@link ExtractBoundConnection.admit}.
 */
export class ExtractBoundConnection implements Connection, ReadsOwnSession {
   /** Extracts refused at load, by address: the refusing finding. */
   private readonly refusals = new Map<string, ExtractRefusal>();
   /**
    * The generation each address last served here (the binding store's
    * memory, `ServedGenerations`): a manifest that names a newer one this
    * replica has not found yet keeps it serving.
    */
   private readonly lastServed = new ServedGenerations();
   /** The catalog-unreadable problem last logged, until a read succeeds. */
   private catalogUnreadableLogged: string | undefined;
   /** The last problem logged for each address, so a problem logs once. */
   private readonly problemLogged = new Map<string, string>();
   /**
    * The snapshots each generation table was last read to have been changed
    * by (`snapshotsChangingTables`), by destination, schema, metadata schema
    * and table, at most {@link KNOWN_CHANGING_TABLES} tables.
    */
   private readonly knownChanging = new Map<string, ReadonlySet<number>>();
   /**
    * The settings each destination connection's sessions are opened with. An
    * edit since does not reach them, so a statement is judged by the place it
    * reads.
    */
   private readonly attachedWith = new WeakMap<Connection, ApiConnection>();
   /** The addresses last answered with one stand-in column, their query not compiling. */
   readonly standIns = new Set<string>();
   /** Predictions in flight or made, by address. */
   private readonly predictions = new Map<
      string,
      Promise<
         | { columns: ExtractColumn[]; refused?: ExtractRefusal }
         | { error: string }
      >
   >();

   constructor(
      private readonly args: {
         name: string;
         managed: Connection;
         env: ExtractEnvironment;
         /** The package whose extracts these are, for a refusal's finding. */
         packageName?: string;
         destination: ExtractDestination | undefined;
         /** Why there is no destination, when there is none. */
         unreachable?: string;
         targets: ReadonlyMap<string, BoundTarget>;
         digest: string;
         predictor: ExtractColumnPredictor;
         compile: (d: ExtractDeclaration) => Promise<CompiledExtractQuery>;
         /** Why an extract that has no columns is refused alone, where that waits for a job. */
         refusedNow?: (
            d: ExtractDeclaration,
         ) => Promise<ExtractRefusal | undefined>;
         /** The Malloy dialect of an origin connection, when it resolves. */
         originDialect: (connection: string) => Promise<string | undefined>;
         /** A Postgres origin's server_encoding (undefined for any other origin). */
         originEncoding: (connection: string) => Promise<string | undefined>;
         /** The bound manifest entries that name an extract's generation. */
         manifestEntries: () => readonly ExtractManifestEntry[];
         /** Where the package's bound builds are; undefined before it binds any. */
         places?: () => ExtractPlaces | undefined;
         /** Report what the describe noticed of a declaration's columns. */
         notices: (d: ExtractDeclaration, notices: ExtractNotice[]) => void;
         /** Report an origin-state finding a declaration's bound generation outlasts, or none. */
         outlasted: (d: ExtractDeclaration, finding?: ExtractRefusal) => void;
         /** See {@link ExtractBinder.setUpstreamRefusals}. */
         upstreamRefusals: () => UpstreamRefusals;
         /** See {@link ExtractBinder.setCopyChecks}. */
         copyCheck?: (declared: string) => CopyCheck | undefined;
         /** What the last check found of the origin of the extract at an address; undefined before one. */
         originFindings?: (
            address: string,
         ) => readonly ExtractRefusal[] | undefined;
      },
   ) {
      recordExtractBoundConnection(this, args.managed, () => this.scope());
   }

   /**
    * See {@link ReadsOwnSession.sessionCollation}: of the destination's
    * session, or of the managed connection's with no destination, for the
    * collation facts that a bind records.
    */
   async sessionCollation(): Promise<string> {
      const session = this.args.destination
         ? await this.destinationConnection()
         : this.args.managed;
      const { rows } = await runInternalSQL(
         session,
         "SELECT current_setting('default_collation') AS c",
      );
      if (rows.length !== 1) throw new Error("default collation not read");
      return String((rows[0] as { c?: unknown }).c ?? "");
   }

   get name(): string {
      return this.args.name;
   }

   get dialectName(): string {
      return this.args.managed.dialectName;
   }

   getDigest(): string {
      return this.args.digest;
   }

   /** Each target this connection binds: its address and its declared target. */
   get targetNames(): { address: string; declared: string }[] {
      return [...this.args.targets.values()].map((t) => ({
         address: t.address,
         declared: t.declared,
      }));
   }

   /**
    * What is known of `target`'s origin, its first finding when it has any:
    * the last check's, else its load's own describe's. A target whose shape
    * its load could not read keeps that until a load reads it.
    */
   private originStateOf(target: BoundTarget): ExtractRefusal | undefined {
      const checked = target.declaration.shapeUndecided
         ? undefined
         : this.args.originFindings?.(target.address);
      return checked ? checked[0] : target.originState;
   }

   /** Every finding of {@link originStateOf}'s describe. */
   private originFindingsOf(
      target: BoundTarget,
   ): readonly ExtractRefusal[] | undefined {
      const checked = this.args.originFindings?.(target.address);
      return checked?.length ? checked : target.declaration.originFindings;
   }

   /** Each target with an address, and the declaration it binds. */
   get addressed(): { declaration: ExtractDeclaration; address: string }[] {
      return [...this.args.targets.values()].filter((t) => !t.unaddressable);
   }

   /** The addresses refused here only because their query did not compile when a reader asked. */
   private readonly undescribed = new Set<string>();

   /** Its origin was described, finding nothing: what an earlier read refused no longer holds. */
   originDescribed(address: string): void {
      if (this.undescribed.delete(address)) this.refusals.delete(address);
   }

   /** The addresses this binding binds, lower case: what its readers compile to. */
   get addresses(): ReadonlySet<string> {
      return new Set([...this.args.targets.values()].map((t) => t.address));
   }

   /**
    * The path this binding answers each target's readers at
    * (`<destination>.<schema>.<address>`), by target, both lower case: a
    * schema it answers carries it as its `tablePath`.
    */
   get qualifiedAddresses(): ReadonlyMap<string, string> {
      return new Map(
         [...this.args.targets].map(([target, t]) => [
            target,
            t.qualified.toLowerCase(),
         ]),
      );
   }

   /**
    * How this binding moves an ordinary table to its storage destination
    * ({@link destinationTablePath}), when it has one: the path a table it
    * is asked for is read at.
    */
   get moves(): DestinationMove | undefined {
      const destination = this.args.destination;
      return destination
         ? {
              connection: this.args.name,
              destination: destination.name,
              schemas: this.readable(),
           }
         : undefined;
   }

   /** The destination this binding's extracts are built in, when one is configured. */
   get destination(): ExtractDestination | undefined {
      return this.args.destination;
   }

   /**
    * Each target's verdict at load: the finding it carries, when it carries
    * one (why it has no address, what its prediction refused, or the
    * origin's state its address outlived), and whether the manifest bound
    * at (re)load binds a generation at the address it has.
    */
   async loadVerdicts(
      entries: readonly ExtractManifestEntry[],
      waits?: ExtractPlanWaits,
   ): Promise<
      {
         declaration: ExtractDeclaration;
         finding?: ExtractRefusal;
         generationBound: boolean;
      }[]
   > {
      return (await this.boundTargets(waits)).map(({ target, refusal }) => {
         const finding = refusal ?? this.originStateOf(target);
         return {
            declaration: target.declaration,
            ...(finding ? { finding } : {}),
            // An unaddressable target's refusal fails the load or refuses it
            // whatever is bound (its one origin-state code is
            // extract-origin-unreachable, which never fails a load), so
            // whether its refused name binds decides nothing.
            generationBound:
               !!this.args.destination &&
               "table" in
                  generationOf(
                     entries,
                     target,
                     this.args.destination.name,
                     Date.now(),
                  ),
         };
      });
   }

   /**
    * Each target this binding binds, with why it was refused at load when
    * it was: refused for want of an address, or by its describe (a target
    * whose query was never described is described now, once), within a plan's
    * `waits` when one asks.
    */
   async boundTargets(
      waits?: ExtractPlanWaits,
   ): Promise<{ target: BoundTarget; refusal?: ExtractRefusal }[]> {
      const out: { target: BoundTarget; refusal?: ExtractRefusal }[] = [];
      // Each prediction compiles its target's query on this thread first.
      const yielder = createEventLoopYielder();
      for (const target of this.args.targets.values()) {
         await yielder.maybeYield();
         if (target.unaddressable) {
            out.push({ target, refusal: target.unaddressable });
            continue;
         }
         const predicting = () => {
            let predicted = this.predictions.get(target.address);
            if (!predicted) {
               predicted = predictingNow.run(new Set([target.address]), () =>
                  this.predict(target),
               );
               this.predictions.set(target.address, predicted);
            }
            return predicted;
         };
         // One whose origin never answers must not hold the others, nor the
         // package's plan, which waits for this. One made before waits for
         // nothing.
         const wait = () =>
            waits
               ? waits.ownRead(target.declaration, predicting)
               : new DescribeDeadline(DEFAULT_DESCRIBE_TIMEOUT_MS).bound(
                    target.declared,
                    predicting(),
                 );
         const prediction =
            (await settledValue(this.predictions.get(target.address))) ??
            (await wait().catch((error: unknown) => ({
               error: failureTextOf(error),
            })));
         // Predicted again when asked again: its origin may answer then.
         if ("error" in prediction) this.predictions.delete(target.address);
         const refusal = "error" in prediction ? undefined : prediction.refused;
         if (refusal) this.refusals.set(target.address, refusal);
         out.push({ target, ...(refusal ? { refusal } : {}) });
      }
      return out;
   }

   /**
    * What each target's readers get here now, as `/status` reports it
    * (`ExtractStatus`): refused at load, bound to a generation (or expired
    * past its `freshness.max=`), or not built, with the generation the
    * bound manifest names and why its entry does not serve, when it does
    * not.
    */
   async statuses(
      now: number = Date.now(),
   ): Promise<components["schemas"]["ExtractStatus"][]> {
      const targets = await this.boundTargets();
      const d = this.args.destination;
      const destination = d
         ? await this.destinationConnection().catch(() => undefined)
         : undefined;
      const states = destination
         ? await this.targetStates(
              targets.map((t) => t.target),
              destination,
              now,
           ).catch((error: unknown) => {
              logger.warn("Extract statuses could not be read", {
                 destination: d?.name,
                 code: errorCodeOf(error),
              });
              return undefined;
           })
         : undefined;
      const entries = d ? this.args.manifestEntries() : [];
      const upstreamRefusalOf = this.args.upstreamRefusals();
      return targets.map(({ target, refusal }) => {
         const declaration = target.declaration;
         const originState = this.originStateOf(target);
         const { modelPath, ...form } = extractTargetForm(declaration);
         const base = {
            target: target.declared,
            ...form,
            modelPath,
            address: target.address,
         };
         const max = declaration.freshnessMax
            ? freshnessWindowSeconds(declaration.freshnessMax)
            : undefined;
         const named = entries.filter(
            (e) =>
               typeof e.extract?.target === "string" &&
               e.extract.target.toLowerCase() === target.declared.toLowerCase(),
         );
         const manifestGeneration =
            named.length === 1 ? entryGeneration(named[0]) : undefined;
         const finding = (found: ExtractRefusal) => ({
            code: found.code as components["schemas"]["ExtractFindingCode"],
            severity: "error" as const,
            location: {
               file: declaration.modelPath,
               line: declaration.at.line,
               ...form,
            },
            message: found.message,
            why: found.why ?? "",
            ...(found.detail !== undefined ? { detail: found.detail } : {}),
            fix: found.fix ?? [],
            into: intoOf(declaration),
         });
         // The finding, and every finding of its kind: an origin's describe
         // may find several (a column each), and an author fixes them all
         // at once.
         const reported = (found: ExtractRefusal) => {
            const all =
               found.findings ??
               (found === originState
                  ? this.originFindingsOf(target)
                  : undefined);
            return {
               finding: finding(found),
               findings: (all && all.length > 0 ? all : [found]).map((f) =>
                  finding(f as ExtractRefusal),
               ),
            };
         };
         const state = states?.get(target.address);
         const upstream = upstreamRefusalOf(target.declared);
         if (upstream) {
            return {
               ...base,
               state: "refused" as const,
               ...reported(upstream),
               ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
            };
         }
         // A finding of the origin's state a bound generation outlasts
         // leaves it bound, its finding set.
         // One no bound generation outlasts is refused, as its readers are.
         const held = refusal ?? originState;
         const outlasted = held && state?.state === "bound" ? held : undefined;
         // A describe the session broker turned away refuses nothing: the
         // extract awaits its build, or keeps serving what is bound.
         const turnedAway =
            held !== undefined &&
            held === originState &&
            describeTurnedAwayByBroker(held);
         if (held && !outlasted && !turnedAway) {
            return {
               ...base,
               state: "refused" as const,
               ...reported(held),
               ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
            };
         }
         const common = {
            ...base,
            ...(manifestGeneration !== undefined ? { manifestGeneration } : {}),
            ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
         };
         if (state?.state === "catalog_unreadable" || (!states && d)) {
            return {
               ...common,
               state: "catalog_unreadable" as const,
               problem:
                  state?.state === "catalog_unreadable"
                     ? state.problem
                     : "the destination's catalog could not be read",
            };
         }
         if (state?.state === "refused") {
            return {
               ...common,
               state: "refused" as const,
               ...reported(state.refusal),
            };
         }
         if (!state || state.state !== "bound") {
            const problem =
               state?.state === "awaiting_build" && state.problem
                  ? state.problem === "not found"
                     ? `the generation the manifest names, ${String(manifestGeneration)}, was not found in the destination`
                     : state.problem
                  : undefined;
            return {
               ...common,
               state: "awaiting_build" as const,
               ...(problem ? { problem } : {}),
            };
         }
         const served = state.served;
         const asOf = dateOf(served.dataAsOf)!.getTime();
         const facts = extractFreshnessFacts(declaration, served.dataAsOf);
         const report = outlasted ?? this.copiesReported.get(target.address);
         const expired = state.expired === true;
         const bound = freshnessBoundSeconds(facts);
         // A time past the last a `Date` holds has no ISO form: left
         // unreported rather than failing the whole status.
         const expiresAt =
            bound === undefined ? undefined : new Date(asOf + bound * 1000);
         const lagging =
            manifestGeneration !== undefined &&
            manifestGeneration !== served.generation;
         return {
            ...common,
            state: expired ? ("expired" as const) : ("bound" as const),
            ...(report ? reported(report) : {}),
            physicalTableName: served.table,
            destination: d!.name,
            generation: served.generation,
            dataAsOf: served.dataAsOf,
            ...(served.incremental && served.snapshot !== undefined
               ? { snapshot: served.snapshot }
               : {}),
            ...(expiresAt && !Number.isNaN(expiresAt.getTime())
               ? { expiresAt: expiresAt.toISOString() }
               : {}),
            ...(state.problem
               ? { problem: state.problem }
               : lagging
                 ? {
                      problem: `the generation the manifest names, ${manifestGeneration}, is not in the destination yet; generation ${served.generation} serves until it is`,
                   }
                 : {}),
         };
      });
   }

   /**
    * The schemas the managed connection may read, lower case, never a schema
    * a storage destination writes into: this destination's extract schema is
    * read only as {@link boundCatalogReads} admits, and another
    * destination's not at all.
    */
   private readable(): ReadonlySet<string> {
      return readableBeside(
         this.args.destination,
         managedSchemasOf(this.args.managed) ?? MAIN_ONLY,
         publisherSchemasOf(this.args.managed),
      );
   }

   /**
    * What this connection's SQL may name; undefined with no destination,
    * when it reads through the managed connection itself, held to that
    * connection's own scope. A compiled model names the addresses; a
    * statement, once renamed, names only the generations `extracts` lists.
    */
   private scope(
      extracts: ReadonlySet<string> = this.addresses,
   ): BoundCatalogScope | undefined {
      const destination = this.args.destination;
      if (!destination) return undefined;
      return {
         catalog: destination.name.toLowerCase(),
         schemas: this.readable(),
         extractSchema: destination.schema.toLowerCase(),
         extracts,
         targets: new Set(this.args.targets.keys()),
      };
   }

   /** Whether a `.table()` path names a declared target. */
   namesTarget(path: string): boolean {
      return this.targetOf(path) !== undefined;
   }

   /** The declared target a `.table()` path names, when it names one. */
   private targetOf(
      path: string,
      catalog = this.args.name,
   ): BoundTarget | undefined {
      const table = extractTargetTableOf(catalog, path);
      return table === undefined ? undefined : this.args.targets.get(table);
   }

   /** The destination's connection now: a pool member of the current generation. */
   private async destinationConnection(): Promise<Connection> {
      const destination = this.args.destination;
      if (!destination) {
         throw new BadRequestError(
            this.args.unreachable ?? "extract-destination-unconfigured",
         );
      }
      const config = this.args.env.destinationConfig();
      const connection = (await config.connections.lookupConnection(
         destination.name,
      )) as Connection;
      const settings = settingsIn(this.args.env, config, destination.name);
      if (settings) this.attachedWith.set(connection, settings);
      return connection;
   }

   /**
    * {@link destinationConnection} for a query, which is told to retry when
    * it fails. A schema read keeps the lookup's own error, which its compile
    * reports.
    */
   private async destinationToRead(): Promise<Connection> {
      return this.destinationConnection().catch((error: unknown) => {
         throw this.unreadable(error);
      });
   }

   /** {@link asUnreadableCatalog} for the destination, logged. */
   private unreadable(error: unknown): unknown {
      const answered = asUnreadableCatalog(
         error,
         this.args.destination?.name ?? this.args.name,
      );
      if (answered !== error) this.unreadableProblem(error);
      return answered;
   }

   async fetchSchemaForTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      return this.readTableSchemas(tables, options, false);
   }

   /**
    * The binding check's fresh read of `tables` (docs/inputs.md, §4): each
    * path resolved as {@link fetchSchemaForTables} resolves it, then read
    * past the schema caches of the connections it reads, without writing
    * them.
    */
   async uncachedSchemaRead(tables: Record<string, string>): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      return this.readTableSchemas(tables, {}, true);
   }

   /** {@link uncachedSchemaRead} for an `.sql()` source's output. */
   async uncachedSqlRead(
      sqlRef: SQLSchemaRequest,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      return this.readSqlSchema(sqlRef, {}, true);
   }

   private async readTableSchemas(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
      /** The binding check's read: past every schema cache. */
      fresh: boolean,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      const schemas: Record<string, TableSourceDef> = {};
      const errors: Record<string, string> = {};
      const pending: Record<string, string> = {};
      for (const [key, path] of Object.entries(tables)) {
         const target = this.targetOf(path);
         if (target) {
            const read = await this.targetSchema(path, target, options, fresh);
            if ("error" in read) errors[key] = read.error;
            else schemas[key] = read.schema;
            continue;
         }
         pending[key] = path;
      }
      if (Object.keys(pending).length === 0) return { schemas, errors };
      // No destination: the managed connection reads its own tables, as it
      // would with no extract declared; only the targets fail.
      if (!this.args.destination) {
         const own = await readTablesOn(
            this.args.managed,
            pending,
            options,
            fresh,
         );
         return {
            schemas: {
               ...schemas,
               ...(own.schemas as Record<string, TableSourceDef>),
            },
            errors: { ...errors, ...own.errors },
         };
      }
      const destination = await this.destinationConnection();
      for (const [key, path] of Object.entries(pending)) {
         if (this.namesExtractSchema(path.split("."))) {
            errors[key] = ownRefusal(
               extractReadOutOfScopeMessage(
                  "A .table() source",
                  this.args.name,
                  `'${path}'`,
               ),
            );
            continue;
         }
         const moved = this.moved(path);
         if (typeof moved !== "string") {
            errors[key] = ownRefusal(moved.error);
            continue;
         }
         const refusal = await managedTablePathRefusal(
            path,
            this.args.name,
            this.readable(),
         );
         if (refusal) {
            errors[key] = ownRefusal(
               managedCatalogMessage(
                  "A .table() source",
                  this.args.name,
                  refusal,
               ),
            );
            continue;
         }
         const [catalog, schema, table] = moved.split(".");
         const readable = await managedTablesReadableOn(
            destination,
            this.args.managed,
            { connection: this.args.name, tables: [[catalog, schema, table]] },
         ).catch(() => false);
         if (!readable) {
            // A table that is not there says so as DuckDB does, so the
            // binding check reads it as missing (load-table-missing), never
            // as a read that could not finish.
            errors[key] = (await this.tableExists(destination, moved))
               ? `${this.args.name}.table('${path}') is not a base table made only of files ${this.args.name} may read`
               : `Catalog Error: Table with name ${table} does not exist!`;
            continue;
         }
         const fetched = await readTablesOn(
            destination,
            { [key]: moved },
            options,
            fresh,
         );
         const schemaOf = fetched.schemas[key] as TableSourceDef | undefined;
         if (schemaOf) {
            schemas[key] = {
               ...schemaOf,
               connection: this.args.name,
               tablePath: moved,
            };
         } else {
            errors[key] = fetched.errors[key] ?? `no schema for ${path}`;
         }
      }
      return { schemas, errors };
   }

   /**
    * Whether the destination's catalog holds table `moved`
    * (`<catalog>.<schema>.<table>`), a view included. True when the catalog
    * cannot be read: only a table known to be gone is said to be.
    */
   private async tableExists(
      destination: Connection,
      moved: string,
   ): Promise<boolean> {
      const [catalog, schema, table] = moved.split(".");
      try {
         const [row] = (
            await this.internalSQL(
               destination,
               `SELECT count(*) AS n FROM information_schema.tables WHERE lower(table_catalog) = ${literal(catalog.toLowerCase())} AND lower(table_schema) = ${literal(schema.toLowerCase())} AND lower(table_name) = ${literal(table.toLowerCase())}`,
            )
         ).rows as { n?: unknown }[];
         return Number(row?.n) > 0;
      } catch {
         return true;
      }
   }

   /**
    * Whether `parts` name a table of the destination's extract schema, as
    * the managed connection names it (`<schema>.<table>`, or
    * `<connection>.<schema>.<table>`) or as the destination writes it
    * (`<destination>.<schema>.<table>`). Model text reads none by name
    * (`extract-read-out-of-scope`): only through its own extracts' targets.
    */
   private namesExtractSchema(parts: readonly string[]): boolean {
      const d = this.args.destination!;
      const folded = parts.map((p) => p.replace(/^"|"$/g, "").toLowerCase());
      const [catalog, schema, table] =
         folded.length === 2 ? [undefined, ...folded] : folded;
      const catalogs = [d.name.toLowerCase(), this.args.name.toLowerCase()];
      return (
         (folded.length === 2 ||
            (folded.length === 3 && catalogs.includes(catalog!))) &&
         schema === d.schema.toLowerCase() &&
         isPlainTableName(table ?? "")
      );
   }

   /** Where a non-target path moves on the destination, or why it may not. */
   private moved(path: string): string | { error: string } {
      const destination = this.args.destination!;
      const placed = destinationTablePath(path, {
         connection: this.args.name,
         destination: destination.name,
         schemas: this.readable(),
      });
      if (!placed) {
         return {
            error: managedCatalogMessage(
               "A .table() source",
               this.args.name,
               `'${path}'`,
            ),
         };
      }
      return placed;
   }

   /**
    * The schema of `target`'s bound generation, named as its reader wrote
    * it, as a prediction is; undefined when none is bound.
    */
   private async generationSchema(
      target: BoundTarget,
      path: string,
      destination: Connection,
      options: FetchSchemaOptions,
      fresh: boolean,
   ): Promise<{ schema: TableSourceDef } | { error: string } | undefined> {
      const d = this.args.destination;
      if (!d || target.unaddressable) return undefined;
      const state = (await this.targetStates([target], destination)).get(
         target.address,
      );
      if (state?.state === "catalog_unreadable")
         return { error: state.problem };
      if (state?.state !== "bound") return undefined;
      const read = await this.copySchema(
         state.served,
         d,
         destination,
         options,
         fresh,
      );
      return "schema" in read
         ? {
              schema: {
                 // The connection keeps its own, and a compile writes to what it is given.
                 ...structuredClone(read.schema),
                 name: `${this.args.name}:${path}`,
                 connection: this.args.name,
                 tablePath: target.qualified,
              },
           }
         : read;
   }

   /** The columns of one generation as its readers get them: at its snapshot, whatever its table became since. */
   private async copySchema(
      { table, snapshot }: CopyRead,
      { name, schema }: ExtractDestination,
      destination: Connection,
      options: FetchSchemaOptions,
      fresh: boolean,
   ): Promise<{ schema: TableSourceDef } | { error: string }> {
      const path = [name, schema, table]
         .map((part) => quoteIdentifier(part, "duckdb"))
         .join(".");
      const { structDef, error } = (await readSqlOn(
         destination,
         {
            connection: name,
            selectStr: `SELECT * FROM ${path} AT (VERSION => ${snapshot})`,
         } as SQLSchemaRequest,
         options,
         fresh,
      ).catch((failed: unknown) => ({
         structDef: undefined,
         error: errMessage(failed),
      }))) as { structDef?: SQLSourceDef; error?: string };
      if (!structDef) return { error: error ?? `no schema for ${table}` };
      return {
         schema: {
            type: "table",
            name: table,
            dialect: structDef.dialect,
            connection: name,
            tablePath: `${name}.${schema}.${table}`,
            fields: structDef.fields,
         },
      };
   }

   /** What the check of each generation's columns found, by {@link copyKey}: they never change. */
   private readonly copiesChecked = new Map<
      string,
      Promise<{ found?: ExtractRefusal } | { error: string }>
   >();

   /** What `judge` finds of `copy`, read once. */
   private checkedCopy(
      copy: CopyRead,
      judge: CopyCheck["judge"],
      d: ExtractDestination,
      destination: Connection,
   ) {
      const key = copyKey(copy);
      const known = this.copiesChecked.get(key);
      if (known) return known;
      const checked = this.copySchema(copy, d, destination, {}, true).then(
         (read) => {
            if (!("error" in read)) return { found: judge(read.schema) };
            // The next reader asks again.
            this.copiesChecked.delete(key);
            return { error: redactSecrets(this.asWritten(read.error)) };
         },
      );
      this.copiesChecked.set(key, checked);
      return checked;
   }

   /** The copies that differ and are only reported, by address. */
   private readonly copiesReported = new Map<string, ExtractRefusal>();

   /** `state` of `target`, once the copy that it names was checked. */
   private async afterCopyCheck(
      target: BoundTarget,
      state: TargetState,
      destination: Connection,
   ): Promise<TargetState> {
      const d = this.args.destination;
      const check = this.args.copyCheck?.(target.declared);
      if (state.state !== "bound" || !d || !check) return state;
      const copy = await this.checkedCopy(
         state.served,
         check.judge,
         d,
         destination,
      );
      this.copiesReported.delete(target.address);
      if ("found" in copy && copy.found) {
         if (check.refuses) return { state: "refused", refusal: copy.found };
         this.copiesReported.set(target.address, copy.found);
      }
      if (!("error" in copy) || !check.refuses) return state;
      this.logProblem(target, copy.error);
      return { state: "catalog_unreadable", problem: copy.error };
   }

   /** See {@link ExtractBinder.refusalToBuildFrom}. */
   async refusalToBuildFrom(
      declared: string,
      read: CopyRead,
   ): Promise<SourceRefusedError | undefined> {
      const target = this.targetDeclared(declared);
      const d = this.args.destination;
      const check = target && this.args.copyCheck?.(target.declared);
      if (!target || !d || !check?.refuses) return undefined;
      const connection = await this.destinationToRead();
      const copy = await this.checkedCopy(read, check.judge, d, connection);
      if ("error" in copy) {
         this.logProblem(target, copy.error);
         throw new ExtractCatalogUnreadableError(
            `${target.declared} cannot be read now: ${unreadableCatalog(d.name)}. Retry shortly`,
         );
      }
      return copy.found && this.refusedBy(target, copy.found);
   }

   /** See {@link ExtractBinder.servedCopyRefusal}. */
   async servedCopyRefusal(
      declared: string,
   ): Promise<SourceRefusedError | undefined> {
      const target = this.targetDeclared(declared);
      const d = this.args.destination;
      const check = target && this.args.copyCheck?.(target.declared);
      if (!target || !d || !check?.refuses) return undefined;
      const named = this.args
         .manifestEntries()
         .find((e) => e.extract?.target?.toLowerCase() === declared);
      const table = named?.physicalTableName;
      const snapshot = named?.extract?.snapshot;
      const known =
         table !== undefined && snapshot !== undefined
            ? this.copiesChecked.get(copyKey({ table, snapshot }))
            : undefined;
      const found = known && (await known);
      // Most queries end here, with no read of the catalog.
      if (found && "found" in found && !found.found) return undefined;
      const destination = await this.destinationToRead();
      const state = (await this.resolvedStates([target], destination)).get(
         target.address,
      );
      if (state?.state !== "bound") return undefined;
      const copy = await this.checkedCopy(
         state.served,
         check.judge,
         d,
         destination,
      );
      return "found" in copy && copy.found
         ? this.refusedBy(target, copy.found)
         : undefined;
   }

   private targetDeclared(declared: string): BoundTarget | undefined {
      return [...this.args.targets.values()].find(
         (each) => each.declared.toLowerCase() === declared.toLowerCase(),
      );
   }

   private refusedBy(
      target: BoundTarget,
      { code, message, fixedBy }: ExtractRefusal,
   ): SourceRefusedError {
      return this.unavailable(
         "EXTRACT_REFUSED",
         target,
         `${code}: ${message}`,
         { findingCode: code },
         fixedBy,
      );
   }

   /**
    * A target's schema: its bound generation's, else a prediction's. Either
    * way its readers compile to its address, which each statement renames
    * to the generation bound then. A refused extract's readers compile too,
    * and fail `SOURCE_REFUSED` (its own `extract-*` finding) when
    * they run.
    */
   private async targetSchema(
      path: string,
      target: BoundTarget,
      options: FetchSchemaOptions,
      fresh = false,
   ): Promise<{ schema: TableSourceDef } | { error: string }> {
      if (this.args.destination) {
         const built = await this.generationSchema(
            target,
            path,
            await this.destinationConnection(),
            options,
            fresh,
         );
         if (built && "schema" in built) return built;
         if (options.refreshTimestamp !== undefined) {
            this.predictions.delete(target.address);
         }
      }
      return this.predictedTarget(path, target);
   }

   /**
    * The schema that a build of the target `path` names would give now,
    * whatever is built; undefined when `path` names no target. `compiled`: its
    * query, which is then not compiled here, nor what was predicted before kept.
    */
   async predictedSchema(
      path: string,
      compiled?: OwnQueryCompiled,
   ): Promise<{ schema: TableSourceDef } | { error: string } | undefined> {
      const target = this.targetOf(path);
      if (!target) return undefined;
      if (compiled) {
         this.predictions.set(
            target.address,
            this.predict(target, async () => {
               if ("error" in compiled) throw new Error(compiled.error);
               return compiled;
            }),
         );
      }
      return this.predictedTarget(path, target);
   }

   /** The columns of the copy that `path`'s readers are bound to; undefined when there is none. */
   async copiedSchema(
      path: string,
   ): Promise<{ schema: TableSourceDef } | undefined> {
      const target = this.targetOf(path);
      if (!target || !this.args.destination) return undefined;
      const copy = await this.generationSchema(
         target,
         path,
         await this.destinationConnection(),
         {},
         false,
      );
      return copy && "schema" in copy ? copy : undefined;
   }

   private async predictedTarget(
      path: string,
      target: BoundTarget,
   ): Promise<{ schema: TableSourceDef } | { error: string }> {
      if (!this.args.destination) {
         return {
            error: `extract-destination-unconfigured: ${destinationUnconfigured(target.declared, this.args.name)}`,
         };
      }
      const destination = await this.destinationConnection();
      // An extract query that reads its own target, directly or through
      // another extract's, would wait on its own prediction.
      const predicting = predictingNow.getStore() ?? new Set<string>();
      if (predicting.has(target.address)) {
         return {
            error: readsOwnTarget(target.declared),
         };
      }
      let predicted = this.predictions.get(target.address);
      if (!predicted) {
         predicted = predictingNow.run(
            new Set([...predicting, target.address]),
            () => this.predict(target),
         );
         this.predictions.set(target.address, predicted);
      }
      let prediction = await predicted;
      this.standIns.delete(target.address);
      if ("error" in prediction) {
         this.predictions.delete(target.address);
         const refusal =
            target.unaddressable ??
            (await this.args.refusedNow?.(target.declaration)) ??
            this.originStateOf(target);
         // A published version's contract holds what its readers compiled
         // against: answered with that, the readers' file compiles, a
         // definition naming one of its columns included, and only they are
         // refused when they run (F-58, docs/inputs.md §5).
         const held = this.args.env.contractSchemaOf?.(
            this.args.name,
            target.qualified,
         );
         if (held) {
            if (!refusal) this.undescribed.add(target.address);
            this.refusals.set(
               target.address,
               refusal ?? {
                  code: "extract-origin-incompatible",
                  message: `${target.declared}: ${prediction.error}`,
               },
            );
            return {
               schema: {
                  ...structuredClone(held),
                  name: `${this.args.name}:${path}`,
                  connection: this.args.name,
                  tablePath: target.qualified,
               },
            };
         }
         if (!refusal) return { error: prediction.error };
         // With no contract yet (a first load), a refused extract whose query
         // cannot even be described has no columns to predict. Its readers
         // compile against one stand-in column, so its file compiles and the
         // file's other extracts serve; each reader fails SOURCE_REFUSED (its own extract-* finding)
         // with the refusal when it runs. A reader that names one of its
         // columns still fails its own statement's compile until the version
         // has a contract.
         this.standIns.add(target.address);
         prediction = {
            columns: [{ name: REFUSED_STAND_IN_COLUMN, duckdbType: "VARCHAR" }],
            refused: refusal,
         };
      }
      if (target.unaddressable) {
         this.refusals.set(target.address, target.unaddressable);
      } else if (prediction.refused) {
         this.refusals.set(target.address, prediction.refused);
      } else {
         this.refusals.delete(target.address);
      }
      const select = prediction.columns
         .map(
            (c) =>
               `CAST(NULL AS ${c.duckdbType}) AS ${quoteIdentifier(c.name, "duckdb")}`,
         )
         .join(", ");
      const struct = await readSqlSchema(
         destination,
         {
            connection: this.args.destination.name,
            selectStr: `SELECT ${select}`,
         },
         {},
      );
      if (struct.error || !struct.structDef) {
         return {
            error: `${target.declared}: its predicted columns do not describe (${struct.error ?? "no schema"})`,
         };
      }
      const def = struct.structDef as SQLSourceDef;
      return {
         schema: {
            type: "table",
            name: `${this.args.name}:${path}`,
            dialect: def.dialect,
            connection: this.args.name,
            tablePath: target.qualified,
            // As in `generationSchema`.
            fields: structuredClone(def.fields),
         } as TableSourceDef,
      };
   }

   private async predict(
      target: BoundTarget,
      compile: () => Promise<PredictedFrom> = () =>
         this.args.compile(target.declaration),
   ): Promise<
      { columns: ExtractColumn[]; refused?: ExtractRefusal } | { error: string }
   > {
      let compiled: PredictedFrom;
      try {
         compiled = await compile();
      } catch (error) {
         return {
            error: `${target.declared}: its extract query ${target.declaration.queryName} does not compile on its own (${failureTextOf(error)})`,
         };
      }
      const prediction = await this.args.predictor.predict(
         compiled,
         target.declaration,
      );
      // A notice on a column declared compare="exact" is acknowledged.
      const exact = new Set(
         target.declaration.exactCompare.map((c) => c.toLowerCase()),
      );
      this.args.notices(
         target.declaration,
         (prediction.notices ?? []).filter(
            (n) => !exact.has(n.column.toLowerCase()),
         ),
      );
      if ("refused" in prediction) {
         return { columns: prediction.standIn, refused: prediction.refused };
      }
      const columns = fieldColumns(compiled.fields);
      const incremental = incrementalRefusal(
         target.declaration,
         columns,
         compiled.connectionName,
         await this.args.originDialect(compiled.connectionName),
         // Read only for a string watermark.
         hasStringWatermark(target.declaration, columns)
            ? await this.args.originEncoding(compiled.connectionName)
            : undefined,
      );
      return incremental
         ? { columns: prediction.columns, refused: incremental }
         : { columns: prediction.columns };
   }

   /**
    * A `.sql()` source's schema, its text moved as a `.table()` path is
    * ({@link moveSql}) and admitted as a statement is; its compiled source
    * runs the moved text.
    */
   async fetchSchemaForSQLStruct(
      sqlRef: SQLSchemaRequest,
      options: FetchSchemaOptions,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      return this.readSqlSchema(sqlRef, options, false);
   }

   private async readSqlSchema(
      sqlRef: SQLSchemaRequest,
      options: FetchSchemaOptions,
      fresh: boolean,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      const destinationOf = this.args.destination;
      if (!destinationOf) {
         return readSqlOn(this.args.managed, sqlRef, options, fresh) as Promise<
            | { structDef: SQLSourceDef; error?: undefined }
            | { error: string; structDef?: undefined }
         >;
      }
      const moved = await this.moveSql(sqlRef.selectStr);
      if ("refused" in moved) return { error: ownRefusal(moved.refused) };
      const destination = await this.destinationConnection();
      try {
         await this.admit(moved.sql, destination);
      } catch (error) {
         if (error instanceof BadRequestError) ownRefusal(error);
         return {
            error: this.asWritten(
               error instanceof Error ? error.message : String(error),
            ),
         };
      }
      const fetched = (await readSqlOn(
         destination,
         { ...sqlRef, connection: destinationOf.name, selectStr: moved.sql },
         options,
         fresh,
      )) as { structDef?: SQLSourceDef; error?: string };
      if (!fetched.structDef) {
         return { error: this.asWritten(fetched.error ?? "no schema") };
      }
      return {
         structDef: {
            ...fetched.structDef,
            connection: this.args.name,
            selectStr: moved.sql,
         },
      };
   }

   /**
    * `sql` with each table moved to the destination as a `.table()` path of
    * it moves: a managed table to the destination's name for it, a table of
    * the extract schema named in full as it is. A table at the destination's
    * name is one too: Malloy writes a source given in `%{ }` into the text as
    * it compiled it, at that name. A declared target, or anything else, is
    * refused.
    */
   moveSql(sql: string): Promise<{ sql: string } | { refused: string }> {
      const d = this.args.destination!;
      const what = "A .sql() source";
      return moveTableReferences(sql, (parts): TableMove => {
         const path = parts.join(".");
         const shown = `'${path}'`;
         const catalog =
            parts.length === 3 && parts[0] === d.name.toLowerCase()
               ? d.name
               : this.args.name;
         const target = this.targetOf(path, catalog);
         if (target) {
            return {
               refused: `${what} on '${this.args.name}' names ${shown}, the extract target ${target.declared}: read an extract through its target's .table()`,
            };
         }
         const placed = destinationTablePath(path, {
            connection: catalog,
            destination: d.name,
            schemas: this.readable(),
         });
         if (placed) return { to: placed };
         if (this.namesExtractSchema(parts)) {
            return {
               refused: extractReadOutOfScopeMessage(
                  what,
                  this.args.name,
                  shown,
               ),
            };
         }
         return {
            refused: managedCatalogMessage(what, this.args.name, shown),
         };
      });
   }

   /** `sql` of a saved model, with the address of each target it names in place of the name. */
   private async withAddresses(sql: string): Promise<string> {
      // SQL that cannot be read is refused below, for that reason.
      const named = await atAddresses(
         sql,
         (table) => this.args.targets.get(table)?.qualified,
      );
      return named ?? sql;
   }

   /**
    * `sql` as it may run here: each address it names renamed to the
    * generation bound for it now, and refused unless every extract it names
    * can answer (refused, not built, expired: the module comment) and it
    * reads nothing else past the scope the module comment gives. Returns the
    * statement and the check to run again once it has run.
    */
   async admit(
      sql: string,
      destination: Connection,
   ): Promise<{ sql: string; admission: Admission }> {
      sql = await this.withAddresses(sql);
      const named = [...this.args.targets.values()].filter((t) =>
         sql.toLowerCase().includes(t.address),
      );
      // A file's own SQL source, which names none, is read as ever.
      if (named.length > 0 && this.args.env.comparedLater) {
         throw notCompared(this.args.packageName);
      }
      // Decided once per query, at its pin: the generation each extract
      // reads, the last-served fallback and the expiry, so every statement
      // of one query reads the same generation, and an extract only has to
      // be fresh enough when the query began (extract_pin.ts). Each
      // decision is the relation map's `table:` entry for the extract.
      const relations = pinnedRelations();
      const at = pinnedExtractInstant() ?? new Date();
      const keyOf = (t: BoundTarget) =>
         `table:${this.args.name}:${t.address}` as const;
      const undecided = named.filter(
         (t) => relations?.decided<TargetState>(keyOf(t)) === undefined,
      );
      const fresh =
         undecided.length > 0
            ? await this.targetStates(undecided, destination, at.getTime())
            : new Map<string, TargetState>();
      const states = new Map<string, TargetState>();
      for (const t of named) {
         const state =
            relations?.decided<TargetState>(keyOf(t)) ?? fresh.get(t.address)!;
         relations?.decide(keyOf(t), state, relationEntryOf(state));
         states.set(t.address, state);
      }
      const renames = new Map<string, { table: string; snapshot?: number }>();
      for (const target of named) {
         const state = states.get(target.address)!;
         if (state.state === "refused") {
            if (state.refusal.undecided) {
               throw new BuildPlanRefreshingError(
                  `${target.declared} cannot be read now: ${state.refusal.message}. Retry shortly`,
               );
            }
            throw this.refusedBy(target, state.refusal);
         }
         if (state.state === "catalog_unreadable") {
            throw new ExtractCatalogUnreadableError(
               `${target.declared} cannot be read now: ${unreadableCatalog(this.args.destination!.name)}. Retry shortly`,
            );
         }
         if (state.state === "awaiting_build") {
            // Built or not, it cannot be told: another server may know.
            if (pinnedManifestUnread()) {
               throw new PackageManifestUnavailableError(target.declared);
            }
            if (state.elsewhere) {
               throw new StoredTableUnavailableError({
                  extract: target.declared,
               });
            }
            throw this.unavailable(
               "EXTRACT_AWAITING_BUILD",
               target,
               state.problem
                  ? "its manifest entry was not accepted"
                  : undefined,
            );
         }
         // Past its bound, the one rule every stored table follows
         // (domain/freshness.ts): an extract has no warehouse to fall back
         // to, so its readers are refused (docs/inputs.md, §5).
         if (state.expired) {
            throw extractUnavailable(
               "EXTRACT_EXPIRED",
               target.declared,
               extractTargetForm(target.declaration),
               tableExpiredFinding(
                  target.declared,
                  {
                     environment: this.args.env.environmentName,
                     package: this.args.packageName ?? "",
                  },
                  at,
               ),
            );
         }
         renames.set(target.address, {
            table: state.served.table,
            snapshot: state.served.snapshot,
         });
      }
      // Each generation read at its snapshot: its table holds every later
      // generation built on it too (extract_snapshots.ts).
      const renamed = renameIdentifiers(
         sql,
         renames,
         this.args.destination!.schema.toLowerCase(),
      );
      const scope: BoundCatalogScope = {
         ...this.scope(new Set([...renames.values()].map((r) => r.table)))!,
         snapshots: new Map(
            [...renames.values()].flatMap((r) =>
               r.snapshot !== undefined ? [[r.table, r.snapshot] as const] : [],
            ),
         ),
      };
      const read = await boundCatalogReads(renamed, scope);
      if ("refused" in read) {
         const name = this.args.name;
         throw new BadRequestError(
            read.outOfScope
               ? extractReadOutOfScopeMessage(
                    "A statement",
                    name,
                    this.asWritten(read.refused),
                 )
               : `A statement on '${name}' reads ${this.asWritten(read.refused)}, which it may not: SQL on '${name}' reads one SELECT over tables named in full, in ${name}'s main schema or one its readableSchemas lists, or in the storage destination's extract schema`,
         );
      }
      // A declared target's name in `main` is never read in its place.
      const targets = new Set(this.args.targets.keys());
      const decoy = read.reads.moved.find(
         ([schema, table]) => schema === "main" && targets.has(table),
      );
      if (decoy) {
         const target = this.args.targets.get(decoy[1])!;
         throw this.unavailable(
            "EXTRACT_AWAITING_BUILD",
            target,
            `${this.args.name}.main.${decoy[1]} is not the extract`,
         );
      }
      const snapshot = await this.snapshotOf(destination);
      await this.checkTables(read.reads, destination, scope);
      // What the path report names as having answered (servedBy.extracts).
      const reads = extractReads.getStore();
      if (reads) {
         for (const target of named) {
            const state = states.get(target.address)!;
            if (state.state !== "bound") continue;
            reads.push({
               target: target.declared,
               physicalTableName: state.served.table,
               generation: state.served.generation,
               dataAsOf: state.served.dataAsOf,
               snapshot: state.served.snapshot,
            });
         }
      }
      return { sql: renamed, admission: { snapshot, reads: read.reads } };
   }

   /** What each of `targets` may be read as now, its copy checked. */
   private async targetStates(
      targets: readonly BoundTarget[],
      destination: Connection,
      /** The instant a bound generation's expiry is judged at: the pin's. */
      expiresAt?: number,
   ): Promise<Map<string, TargetState>> {
      const states = await this.resolvedStates(targets, destination, expiresAt);
      await Promise.all(
         targets.map(async (target) => {
            const state = states.get(target.address)!;
            states.set(
               target.address,
               await this.afterCopyCheck(target, state, destination),
            );
         }),
      );
      return states;
   }

   /**
    * The binding store's resolution of each of `targets` (`resolveExtracts`),
    * over the manifest entries the query pinned, read against the
    * destination's catalog.
    */
   private async resolvedStates(
      targets: readonly BoundTarget[],
      destination: Connection,
      expiresAt?: number,
   ): Promise<Map<string, TargetState>> {
      const d = this.args.destination;
      const byAddress = new Map(targets.map((t) => [t.address, t]));
      const upstreamRefusalOf = this.args.upstreamRefusals();
      return resolveExtracts<ExtractRefusal>(
         targets.map((target) => {
            const upstream = upstreamRefusalOf(target.declared);
            const originState = this.originStateOf(target);
            const finding = originState ?? this.refusals.get(target.address);
            return {
               address: target.address,
               declared: target.declared,
               ...(upstream ? { upstream } : {}),
               ...(target.unaddressable
                  ? { unaddressable: target.unaddressable }
                  : {}),
               ...(finding ? { finding } : {}),
               // A describe this server's session broker turned away says
               // nothing of the origin (a check that did not finish).
               ...(originState !== undefined &&
               describeTurnedAwayByBroker(originState)
                  ? { turnedAway: true }
                  : {}),
               queryName: target.declaration.queryName,
               freshness: freshnessSecondsOf(target.declaration),
            };
         }),
         {
            now: Date.now(),
            ...(expiresAt !== undefined ? { expiresAt } : {}),
            entries: d ? this.args.manifestEntries() : [],
            destination: d?.name,
            served: this.lastServed,
            outlasts: (finding, generationBound) =>
               originStateVerdict(finding, generationBound).state === "bound",
            readCatalog: (wanted) => this.generationFacts(wanted, destination),
            standing: (address, { generation, snapshot }, commit) => {
               const settings = this.attachedWith.get(destination);
               if (!settings) {
                  logger.warn(
                     "The settings an extract catalog's session was opened with are not known, so where its builds are was not checked",
                     { connectionName: destination.name },
                  );
                  return "here";
               }
               return (this.args.places?.() ?? new ExtractPlaces()).standing(
                  { address, generation, snapshot },
                  settings,
                  commit,
               );
            },
            unreadable: (error, handles) =>
               this.unreadableProblem(error, handles),
            readable: () => {
               this.catalogUnreadableLogged = undefined;
            },
            problem: (address, problem) =>
               this.logProblem(byAddress.get(address)!, problem),
            outlasted: (address, finding) =>
               this.args.outlasted(
                  byAddress.get(address)!.declaration,
                  finding,
               ),
         },
      );
   }

   /**
    * What `/status` says of a catalog that `error` left unread, also logged:
    * once per failure, not per statement, and again only after a read
    * succeeds, or with another error.
    */
   private unreadableProblem(error: unknown, targets?: number): string {
      // A DuckDB INTERNAL or FATAL error's text can quote a value
      // or a server path: fixed words in its place.
      const text =
         withheldFatalMessage(error) ??
         redactSecrets(this.asWritten(errMessage(error)));
      const problem = `the destination's catalog could not be read: ${text}`;
      if (this.catalogUnreadableLogged !== problem) {
         this.catalogUnreadableLogged = problem;
         logger.warn(
            "Extract binding could not read its destination's catalog",
            {
               destination: this.args.destination?.name,
               code: errorCodeOf(error),
               error: text,
               ...(targets !== undefined ? { targets } : {}),
            },
         );
      }
      return problem;
   }

   /**
    * `text` (a refusal naming what a statement read) naming extract tables
    * as the model writes them: this package's by their target, never an
    * address or a bound generation, and any other package's by no name.
    */
   private asWritten(text: string): string {
      // DuckDB echoes the statement it ran, renamed and cut at a width, as
      // `LINE <n>: …` and a caret: never the caller's text, so never shown.
      const shown = text
         .replace(/^[ \t]*LINE \d+:.*$/gm, "")
         .replace(/^[ \t]*\^[ \t]*$/gm, "")
         .replace(/\n{3,}/g, "\n\n")
         .trimEnd();
      return (
         scrubPhysicalNames(shown, this.args.targets.values())
            // A name cut short anywhere else still names no physical table.
            .replace(
               /[A-Za-z0-9_]*__x(?:[0-9a-f]+|refused)(?:__g[0-9]*)?/g,
               "an extract's table",
            )
      );
   }

   /** Log why `target`'s manifest entry does not serve, once per problem. */
   private logProblem(target: BoundTarget, problem: string): void {
      if (this.problemLogged.get(target.address) === problem) return;
      this.problemLogged.set(target.address, problem);
      logger.warn("Extract manifest entry does not serve", {
         target: target.declared,
         queryName: target.declaration.queryName,
         modelPath: target.declaration.modelPath,
         problem,
      });
   }

   /**
    * After a statement ran: when the catalog committed a snapshot since the
    * check, check its tables again, and refuse the answer when a table is no
    * longer what it was checked to be. The check and the statement are two
    * statements on a session other statements share, so a writer could
    * swap a table for a view between them; this closes that window to a swap
    * made and undone within the one statement.
    */
   private async recheck(
      admission: Admission,
      destination: Connection,
   ): Promise<void> {
      const now = await this.snapshotOf(destination);
      if (now === admission.snapshot) return;
      await this.checkTables(admission.reads, destination, this.scope()!);
   }

   /**
    * Publisher's own SQL on the destination (a check, never the caller's):
    * its errors name extract tables as the model writes them, as a
    * statement's do.
    */
   private internalSQL(
      destination: Connection,
      sql: string,
   ): Promise<MalloyQueryData> {
      return runInternalSQL(destination, sql).catch((error: unknown) => {
         throw this.namedAsWritten(error);
      });
   }

   /** The destination catalog's current snapshot id. */
   private async snapshotOf(destination: Connection): Promise<string> {
      const d = this.args.destination!;
      const rows = (
         await this.internalSQL(
            destination,
            `SELECT id FROM ${quoteIdentifier(d.name, "duckdb")}.current_snapshot()`,
         ).catch((error: unknown) => {
            throw this.unreadable(error);
         })
      ).rows as { id?: unknown }[];
      return String(rows[0]?.id);
   }

   /** Every table `reads` names: a base table of the extract schema, a moved table in scope. */
   private async checkTables(
      reads: BoundReads,
      destination: Connection,
      scope: BoundCatalogScope,
   ): Promise<void> {
      if (reads.extracts.length > 0) {
         const facts = await this.extractFacts(reads.extracts, destination);
         for (const table of new Set(reads.extracts)) {
            if (facts.get(table)?.baseTable) continue;
            const target = this.targetByGeneration(table);
            if (!target) {
               throw new BadRequestError(
                  `A statement on ${this.args.name} reads a table of the storage destination's extract schema that is not a base table`,
               );
            }
            throw this.unavailable(
               "EXTRACT_AWAITING_BUILD",
               target,
               "its table is not a base table",
            );
         }
      }
      if (reads.moved.length > 0) {
         const ok = await managedTablesReadableOn(
            destination,
            this.args.managed,
            {
               connection: this.args.name,
               tables: reads.moved.map(
                  ([s, t]) => [scope.catalog, s, t] as const,
               ),
            },
         ).catch(() => false);
         if (!ok) {
            throw new BadRequestError(
               `A statement on ${this.args.name} reads a table that is not a base table made only of files ${this.args.name} may read`,
            );
         }
      }
   }

   private unavailable(
      // An expired extract's finding is the stored tables' own
      // (tableExpiredFinding), built where it is thrown.
      reason: Exclude<ExtractUnavailableReason, "EXTRACT_EXPIRED">,
      target: BoundTarget,
      detail?: string,
      facts?: { findingCode?: string },
      fixedBy?: ExtractRefusal["fixedBy"],
   ): SourceRefusedError {
      return extractUnavailable(
         reason,
         target.declared,
         extractTargetForm(target.declaration),
         extractUnavailableFinding(
            reason,
            target.declared,
            facts?.findingCode,
            {
               environment: this.args.env.environmentName,
               package: this.args.packageName ?? "",
            },
            new Date(),
            fixedBy,
         ),
         detail,
         facts,
      );
   }

   /** The bound target whose generation `table` is, this binding's. */
   private targetByGeneration(table: string): BoundTarget | undefined {
      for (const t of this.args.targets.values()) {
         if (table.startsWith(generationPrefix(t.address))) return t;
      }
      return undefined;
   }

   /**
    * What the catalog says of each generation `wanted` names, and the one
    * it last served: its table, its snapshot's tag, and the snapshots that
    * changed its table. Throws when the catalog cannot be read.
    */
   private async generationFacts(
      wanted: readonly { named?: ServedGeneration; last?: ServedGeneration }[],
      destination: Connection,
   ) {
      const generations = wanted.flatMap((w) => [
         w.named!,
         ...(w.last ? [w.last] : []),
      ]);
      const facts = await this.extractFacts(
         generations.map((g) => g.table),
         destination,
      );
      const tags = await this.snapshotTags(
         generations.map((g) => g.snapshot),
         destination,
      );
      const changing = await this.snapshotsChangingTables(
         generations,
         destination,
      );
      return { facts, tags, changing };
   }

   /**
    * The snapshots of the destination's catalog known to have changed each
    * table among `generations`, found through its metadata in its
    * configured metadata schema. A table is read again only when one of
    * `generations` names a snapshot not yet known to have changed it: a
    * snapshot that changed a table always did, and whether it still exists
    * is the tag check's, run every time. Metadata that cannot be read
    * throws.
    */
   private async snapshotsChangingTables(
      generations: readonly ServedGeneration[],
      destination: Connection,
   ): Promise<Map<string, ReadonlySet<number>>> {
      const d = this.args.destination!;
      const run = async (sql: string) =>
         (await this.internalSQL(destination, sql)).rows as Record<
            string,
            unknown
         >[];
      // Keyed by everything that finds the table, so a destination rebuilt
      // under another catalog, schema or metadata schema reads afresh.
      const keyOf = (table: string) =>
         JSON.stringify([d.name, d.schema, d.metadataSchema ?? null, table]);
      // Taken once, so a clear while a table is read cannot lose one.
      const known = new Map(
         generations.map((g) => [
            g.table,
            this.knownChanging.get(keyOf(g.table)),
         ]),
      );
      const read = new Set(
         generations
            .filter((g) => !known.get(g.table)?.has(g.snapshot))
            .map((g) => g.table),
      );
      const changing = new Map<string, ReadonlySet<number>>();
      // Every table to read, in one scan of the catalog's snapshots. A read
      // that fails throws: a catalog that cannot be read is never read as a
      // table no snapshot changed.
      const fresh =
         read.size === 0
            ? new Map<string, number[]>()
            : await this.args.env.snapshotsChangingTables(
                 run,
                 d.name,
                 d.metadataSchema,
                 d.schema,
                 [...read],
              );
      for (const table of known.keys()) {
         const cached = known.get(table);
         if (!read.has(table) && cached) {
            changing.set(table, cached);
            continue;
         }
         const found = new Set(fresh.get(table) ?? []);
         if (found.size > 0) {
            if (this.knownChanging.size >= KNOWN_CHANGING_TABLES) {
               this.knownChanging.clear();
            }
            this.knownChanging.set(keyOf(table), found);
         }
         changing.set(table, found);
      }
      return changing;
   }

   /**
    * The tag of each of `snapshots`: its
    * commit's `commit_extra_info` ({@link readSnapshotTag}), as an
    * extract's build writes it, under its author
    * (`SNAPSHOT_AUTHOR`), and the build's id its message names. A snapshot that does not exist, carries no such
    * tag, or was committed by another author, is absent.
    */
   private async snapshotTags(
      snapshots: readonly number[],
      destination: Connection,
   ): Promise<Map<number, CommitTag>> {
      const d = this.args.destination!;
      const ids = [...new Set(snapshots)].filter((s) =>
         Number.isSafeInteger(s),
      );
      const tags = new Map<number, CommitTag>();
      if (ids.length === 0) return tags;
      // One row, the snapshots as a list: the connection caps the rows a
      // statement returns, so a row per snapshot would lose all past it.
      const [listed] = (
         await this.internalSQL(
            destination,
            `SELECT list({'snapshot_id': snapshot_id, 'commit_extra_info': commit_extra_info, 'commit_message': commit_message}) AS l FROM ${quoteIdentifier(d.name, "duckdb")}.snapshots() WHERE snapshot_id IN (${ids.join(", ")}) AND author = ${duckdbString(SNAPSHOT_AUTHOR)}`,
         )
      ).rows as { l?: unknown }[];
      const rows = (Array.isArray(listed?.l) ? listed.l : []) as {
         snapshot_id?: unknown;
         commit_extra_info?: unknown;
         commit_message?: unknown;
      }[];
      for (const row of rows) {
         const tag = readSnapshotTag(row.commit_extra_info);
         if (!tag) continue;
         const nonce = commitNonce(row.commit_message);
         tags.set(Number(row.snapshot_id), { ...tag, ...(nonce && { nonce }) });
      }
      return tags;
   }

   /** Whether each extract table exists, and is one base table, now. */
   private async extractFacts(
      tables: readonly string[],
      destination: Connection,
   ): Promise<Map<string, ExtractTableFacts>> {
      const d = this.args.destination!;
      const names = [...new Set(tables)].map(literal).join(", ");
      const where =
         `lower(database_name) = ${literal(d.name.toLowerCase())} ` +
         `AND lower(schema_name) = ${literal(d.schema.toLowerCase())} `;
      // One row, the tables as a list: the connection caps the rows a
      // statement returns, so a row per table would lose all past it.
      const [listed] = (
         await this.internalSQL(
            destination,
            `SELECT list({'t': t, 'table_type': table_type}) AS l FROM (` +
               `SELECT lower(table_name) AS t, 'BASE TABLE' AS table_type FROM duckdb_tables() WHERE ${where}AND lower(table_name) IN (${names}) ` +
               `UNION ALL SELECT lower(view_name) AS t, 'VIEW' AS table_type FROM duckdb_views() WHERE ${where}AND lower(view_name) IN (${names}))`,
         )
      ).rows as { l?: unknown }[];
      const rows = (Array.isArray(listed?.l) ? listed.l : []) as {
         t?: unknown;
         table_type?: unknown;
      }[];
      const facts = new Map<string, ExtractTableFacts>();
      for (const row of rows) {
         const t = String(row.t);
         const known = facts.get(t);
         facts.set(t, {
            exists: true,
            // Two rows of one name is not one base table.
            baseTable: !known && row.table_type === "BASE TABLE",
         });
      }
      return facts;
   }

   async runSQL(
      sql: string,
      options?: RunSQLOptions,
   ): Promise<MalloyQueryData> {
      if (!this.args.destination) return this.args.managed.runSQL(sql, options);
      const destination = await this.destinationToRead();
      const admitted = await this.admit(sql, destination);
      const result = await destination
         .runSQL(admitted.sql, options)
         .catch((error: unknown) => {
            throw this.namedAsWritten(error);
         });
      await this.recheck(admitted.admission, destination);
      return result;
   }

   /**
    * `error`, raised by the destination running a renamed statement, with
    * its text naming extract tables as the model writes them: a generation
    * or an address never reaches a caller in an error's message.
    */
   private namedAsWritten(error: unknown): unknown {
      if (!(error instanceof Error)) return error;
      error.message = this.asWritten(error.message);
      if (error.stack) error.stack = this.asWritten(error.stack);
      return error;
   }

   async *runSQLStream(
      sql: string,
      options?: RunSQLOptions,
   ): AsyncIterableIterator<QueryRecord> {
      if (!this.args.destination) {
         const managed = this.args.managed;
         if (managed.canStream()) {
            yield* managed.runSQLStream(sql, options);
         } else {
            yield* (await managed.runSQL(sql, options)).rows;
         }
         return;
      }
      const destination = await this.destinationToRead();
      const admitted = await this.admit(sql, destination);
      if (!destination.canStream()) {
         const result = await destination
            .runSQL(admitted.sql, options)
            .catch((error: unknown) => {
               throw this.namedAsWritten(error);
            });
         await this.recheck(admitted.admission, destination);
         for (const row of result.rows) yield row;
         return;
      }
      try {
         yield* destination.runSQLStream(admitted.sql, options);
      } catch (error) {
         throw this.namedAsWritten(error);
      }
      // The stream ends in an error, never complete, when the recheck fails.
      await this.recheck(admitted.admission, destination);
   }

   async estimateQueryCost(sql: string): Promise<QueryRunStats> {
      if (!this.args.destination) {
         return this.args.managed.estimateQueryCost(sql);
      }
      const destination = await this.destinationToRead();
      const admitted = await this.admit(sql, destination);
      return destination
         .estimateQueryCost(admitted.sql)
         .catch((error: unknown) => {
            throw this.namedAsWritten(error);
         });
   }

   isPool(): this is PooledConnection {
      return false;
   }

   canPersist(): this is PersistSQLResults {
      return false;
   }

   canStream(): this is StreamingConnection {
      return true;
   }

   async fetchMetadata(): Promise<Record<string, never>> {
      return {};
   }

   async fetchTableMetadata(): Promise<Record<string, never>> {
      return {};
   }

   /** Owns nothing: the managed connection and the destination are the environment's. */
   async close(): Promise<void> {}

   async idle(): Promise<void> {}
}

/** A main-thread compile's own scan (a what-if's), over the served one. */
/**
 * The connections a compile check opened, by name, each bounded by the
 * check's limit: every lookup in the check reads its one open.
 */
const checkOpens = new AsyncLocalStorage<Map<string, Promise<Connection>>>();

/**
 * What the compiles of one load, or of one compile check, wait for their
 * databases. None in a plan, whose waits have their own limit
 * ({@link ExtractPlanWaits}).
 */
const schemaWaits = new AsyncLocalStorage<SchemaWaits>();
export { DescribeTimeoutError, type SchemaWaits };
export const newSchemaWaits = () =>
   new SchemaWaits(
      DEFAULT_DESCRIBE_TIMEOUT_MS,
      (error) =>
         unreachableError(error) ||
         // node-pg's words where a connect ran out of time.
         /\btimeout expired\b/.test(errMessage(error)),
   );

/** `work`, all of whose scans and lookups wait for their databases within `waits`. */
export const waitingWithin = <T>(
   waits: SchemaWaits,
   work: () => Promise<T>,
): Promise<T> => schemaWaits.run(waits, work);

/** `open`, which opens connection `name`, within the limit of the load that it is for. */
export const openedInTime = <T>(
   name: string,
   open: () => Promise<T>,
): Promise<T> => schemaWaits.getStore()?.ask(name, open) ?? open();

/** An extract that a compile check could not check, since its database did not answer. */
export interface UncheckedExtract {
   modelPath: string;
   message: string;
}
/** Those of one compile check, by file and extract. */
const uncheckedExtracts = new AsyncLocalStorage<
   Map<string, UncheckedExtract>
>();
/** `why`, a failure's text, is read for its limit alone: it can name a host. */
function noteUnchecked(d: ExtractDeclaration, why: string): void {
   const unchecked = uncheckedExtracts.getStore();
   const key = `${d.modelPath}\0${d.queryName}`;
   if (!unchecked || unchecked.has(key)) return;
   const limit = Number(/ within the describe's (\d+) ms/.exec(why)?.[1] ?? 0);
   // A read of a connection already waited for has less: no limit of the check's.
   const within =
      limit >= WHAT_IF_DESCRIBE_TIMEOUT_MS
         ? ` within ${Math.round(limit / 1000)} s`
         : "";
   unchecked.set(key, {
      modelPath: d.modelPath,
      message: `The extract ${d.queryName} was not checked, because the database of ${d.readsConnections.join(", ")} did not answer${within}. Check again once it does`,
   });
}

/**
 * `config`'s connections for a compile check, each waited for no longer than a
 * load waits: Malloy gives a schema read no limit, and a check may hold its
 * package's lock.
 */
export function connectionsWaitedFor(
   config: MalloyConfig,
): LookupConnection<Connection> {
   // The extracts of the same check may have waited for them already.
   const waits = schemaWaits.getStore() ?? newSchemaWaits();
   return {
      lookupConnection: async (name) => {
         const connection = await waits.ask(name ?? "duckdb", () =>
            config.connections.lookupConnection(name),
         );
         // What it waits for, its binder's own compiles ask within their limit.
         return connection instanceof ExtractBoundConnection
            ? connection
            : waits.reading(connection);
      },
   };
}

/** A scan's files under one runtime: each compiled as written, or with some extracts read from their copies. */
interface WrittenFiles {
   runtime: Runtime;
   /** Each declaring file's model, but one that failed ({@link keptModel}). */
   files: Map<string, ModelMaterializer>;
   /** The files that did not compile, or not in time: of these texts alone. */
   fails: Set<string>;
}

/** The translations one scan's compiles share ({@link translationScope}). */
interface ScanTranslations {
   /** Each extract's own text, and the definitions extracts share, by text. */
   ownText: Map<string, ModelMaterializer>;
   /** Each declaring file's model as written, under the scan's connections (extract_live_check.ts). */
   live?: WrittenFiles;
   /**
    * The same, over copies ({@link ExtractBinder.filesOverCopies}), by the
    * extracts left as written. The rest of what they compile from, the texts,
    * the connections and the addresses of the copies, is the scan's, and no
    * given has a value in them.
    */
   overCopies?: Map<string, Promise<WrittenFiles>>;
   /** One runtime for the scan's declaring files, compiled as written, and each file's model. */
   asWritten?: WrittenFiles;
}

/**
 * The translations shared within one binder operation (a scan, a re-root,
 * a plan, a what-if check), by scan. They end with it: nothing a load or a
 * served package does later holds them. A compile outside any operation (a
 * query's prediction) translates on its own.
 */
const translationScope = new AsyncLocalStorage<{
   open: boolean;
   scans: Map<ExtractScan, ScanTranslations>;
}>();

/**
 * Runs `fn` as one binder operation ({@link translationScope}), or within
 * the operation already running. The scope is closed and emptied when `fn`
 * ends: an async resource `fn` creates (a connection it opens, with its
 * sockets and timers) keeps the context alive, and so the scope, but nothing
 * in it.
 */
async function inOneOperation<T>(fn: () => Promise<T>): Promise<T> {
   if (translationScope.getStore()?.open) return fn();
   const scope = {
      open: true,
      scans: new Map<ExtractScan, ScanTranslations>(),
   };
   try {
      return await translationScope.run(scope, fn);
   } finally {
      scope.open = false;
      scope.scans.clear();
   }
}

const whatIf = new AsyncLocalStorage<{
   binder: ExtractBinder;
   scan: ExtractScan;
}>();

/**
 * Whether `text` is `rerooted` with some of its `#@` notes blanked, as a
 * variant blanks a source-level one (persist_blanking.ts): every position
 * byte-equal, but where `rerooted` has a `#@` note (an ANNOTATION token, so
 * never a `#@` inside a string) and `text` has a space. One direction only.
 */
function sameButBlankedNotes(text: string, rerooted: string): boolean {
   if (text.length !== rerooted.length) return false;
   if (text === rerooted) return true;
   const spans = persistNoteSpans(rerooted);
   if (!spans) return false;
   let at = 0;
   for (const [from, to] of spans) {
      if (text.slice(at, from) !== rerooted.slice(at, from)) return false;
      // Each note whole: unchanged, or blank (a CRLF's \r blank or kept).
      const note = rerooted.slice(from, to);
      const held = text.slice(from, to);
      const blank = " ".repeat(note.length);
      if (
         held !== note &&
         held !== blank &&
         !(note.endsWith("\r") && held === `${blank.slice(1)}\r`)
      ) {
         return false;
      }
      at = to;
   }
   return text.slice(at) === rerooted.slice(at);
}

/**
 * A compile asked for package file `modelPath`'s text re-rooted, but the
 * text is not what the package's extract scan read (an edit not yet
 * reloaded, a variant's rewrite of it): its extract targets cannot be
 * re-rooted, and it is never compiled live. Answered as a model that does
 * not compile in the package's current state: 424.
 */
export class ExtractRerootTextChangedError extends ModelCompilationError {
   constructor(readonly modelPath: string) {
      super({
         message: `${modelPath} is not the text its extracts were bound from, so its extract targets cannot be answered from their copies here, and are never answered live: reload the package`,
      });
      this.name = "ExtractRerootTextChangedError";
   }
}

/**
 * A compile read package file `modelPath`, which holds an extract note the
 * package's load did not bind (its scan never read the file): it is never
 * compiled. Answered as a model that does not compile, as
 * {@link ExtractRerootTextChangedError} is.
 */
export class ExtractUnboundError extends ModelCompilationError {
   constructor(readonly modelPath: string) {
      super({ message: unboundExtractMessage(modelPath) });
      this.name = "ExtractUnboundError";
   }
}

/**
 * Whether a connection lookup failed because no connection has that name.
 * A refusal or a transient failure never is, whatever its message quotes.
 */
function isUnknownConnection(error: unknown): boolean {
   if (isLoadRefusal(error) || isTransientDatabaseError(error)) return false;
   return (
      error instanceof UnconfiguredConnectionError ||
      error instanceof ConnectionNotFoundError ||
      (error instanceof Error && /No connection named/.test(error.message))
   );
}

/** A compile error's problem lines, its header and file lines dropped, one space apart. */
function compileErrorsOf(error: unknown): string {
   return (error instanceof Error ? error.message : String(error))
      .split("\n")
      .map((l) => l.trim())
      .filter((l) => /^line \d+:/.test(l))
      .join(" ");
}

/** An origin's failure to describe a query, for an operator: the connection, the query as sent and the error. */
function describeFailureDetail(
   connection: string,
   sql: string | undefined,
   error: unknown,
): string {
   return redactSecrets(
      `connection: ${connection}; query: ${sql ?? "(not sent: it did not compile)"}; error: ${failureTextOf(error)}`,
   );
}

/** Whether `error` is a compile's whose database did not answer, or whose connection could not be opened: Malloy tells the latter by this message alone. */
function notReached(error: unknown): boolean {
   return (
      error instanceof DescribeTimeoutError ||
      unreachableError(error) ||
      /import reference failure/.test(errMessage(error))
   );
}

/** Why a run leaves an extract that cannot be planned now unbuilt. */
export function extractNotBuilt(
   planned: PlannedExtract,
   { code, message, detail }: NonNullable<PlannedExtract["refusal"]>,
   where: { environment: string; package: string },
): SourceRefusedError {
   const finding = extractUnavailableFinding(
      "EXTRACT_REFUSED",
      planned.target,
      code,
      where,
      new Date(),
   );
   const { modelPath, target, sourceName, viewName, queryName } = planned;
   return new SourceRefusedError(target, finding, {
      details: {
         target,
         ...(sourceName && viewName ? { sourceName, viewName } : { queryName }),
         modelPath,
         findingCode: code,
      },
      message: `The extract into ${target} is not built: ${code}: ${message}${detail ? ` (${detail})` : ""}. Any copy it has is kept. Run again once its query can be read.`,
   });
}

/** What kept a query from being compiled, in words that quote nothing of it. */
function unreadWhat(error: unknown): string {
   if (error instanceof NotAskedYetError) {
      return "it is not planned yet, and is tried again";
   }
   if (notReached(error)) {
      return "its database did not answer";
   }
   return unansweredByOrigin(error)
      ? "a table or SQL it reads could not be read: it is missing, or its database refused the read"
      : "it does not compile";
}

/** The table a compile could not read, as the author names it. */
function unreadInputOf(error: unknown): string | undefined {
   const said = (
      error as { problems?: { code?: string; message?: string }[] } | null
   )?.problems?.find((p) => p.code === "failed-to-fetch-table-schema");
   const name = said?.message?.match(/^Error fetching schema for (.+?): /)?.[1];
   return name && redactSecrets(name);
}

/** Whether `error` is an origin's: it could not be reached, or what was read of it could not be. */
function unansweredByOrigin(error: unknown): boolean {
   return (
      error instanceof DescribeTimeoutError ||
      unreachableError(error) ||
      !!(error as { problems?: { code?: string }[] } | null)?.problems?.some(
         (p) =>
            p.code === "failed-to-fetch-table-schema" ||
            p.code === "failed-to-fetch-sql-source-schema" ||
            // A SQL text that its database refused to describe.
            p.code === "invalid-sql-source",
      )
   );
}

/**
 * Whether `error` says an origin could not be reached (a refused or lost
 * connection, a timeout), as against an origin that answered.
 */
function unreachableError(error: unknown): boolean {
   // The transient module's verdict, from a driver's code first and its
   // message after, on the error and on each line a compile reports it in:
   // a refused login, an unknown database or host, and a statement's own
   // timeout are permanent, never unreachable.
   if (isTransientDatabaseError(error)) return true;
   // An AggregateError (node-pg's connect to every address of a name) keeps
   // each attempt's code in `errors`.
   const errors = (error as { errors?: unknown } | null)?.errors;
   if (Array.isArray(errors) && errors.some((e) => unreachableError(e))) {
      return true;
   }
   const message = error instanceof Error ? error.message : String(error);
   const lines = message
      .split("\n")
      .map((l) => l.trim().replace(/^line \d+: /, ""))
      .filter((l) => l !== "");
   return lines.some(
      (l) =>
         isTransientDatabaseError(l) ||
         // A schema read that a load gave up ({@link SchemaWaits}).
         /\bDescribeTimeoutError: /.test(l) ||
         // A schema read whose driver said nothing (an AggregateError's
         // empty message, its codes dropped on the way): never taken for
         // the origin's answer. Refused alone, which fails closed.
         /^Error fetching schema for [^:]*:\s*$/.test(l),
   );
}

/** The origin reads a file's compile could not make: unreachable, or answered without what it reads. */
interface OriginReads {
   unreachable: string[];
   incompatible: string[];
}

/**
 * `connection`, its schema reads recording into `reads` each that throws or
 * fails: an origin that could not be reached, or one that answered without
 * what the file reads (a table it no longer holds). Either is the origin's
 * state, which a bound generation outlasts.
 */
function readsRecorded(
   connection: Connection,
   name: string,
   reads: OriginReads,
): Connection {
   const record = (error: unknown) =>
      (unreachableError(error) ? reads.unreachable : reads.incompatible).push(
         `${name}: ${failureTextOf(error)}`,
      );
   const recorded = async <T>(read: Promise<T>): Promise<T> => {
      let result: T;
      try {
         result = await read;
      } catch (error) {
         record(error);
         throw error;
      }
      const { errors, error } = (result ?? {}) as {
         errors?: Record<string, unknown>;
         error?: unknown;
      };
      for (const message of Object.values(errors ?? {})) record(message);
      if (error !== undefined) record(error);
      return result;
   };
   return withSchemaReads(connection, {
      tables: async (tables, options) =>
         recorded(readTableSchemas(connection, tables, options)),
      sql: async (sentence, options) =>
         recorded(readSqlSchema(connection, sentence, options)),
   });
}

/**
 * `sql`, a `.sql()` text `connection` gave for a source, as a model writes it:
 * an extract-bound view gives the text with its tables at the storage
 * destination's name, and takes it only with `connectionName`, its own. The
 * text of any other connection is as given.
 */
export function sqlAsModelWrites(
   sql: string,
   connection: object,
   connectionName: string,
): Promise<{ sql: string } | { refused: string }> {
   return renameCatalog(
      sql,
      extractScopeOf(connection)?.catalog,
      connectionName,
   );
}

/**
 * `sql`, a text of a version's contract, as managed connection `connectionName`
 * reads it. The storage destination may have had another name when the version was
 * published, and a publish admits no other catalog, so a table in any catalog is one
 * of the connection's own.
 */
export function publishedSqlAsRead(
   sql: string,
   connectionName: string,
): Promise<{ sql: string } | { refused: string }> {
   return renameCatalog(sql, ANY_CATALOG, connectionName);
}

/**
 * How `connection` moves an ordinary table to its storage destination, when
 * it is a package's extract-bound connection with one
 * ({@link ExtractBoundConnection.moves}).
 */
export function destinationMoveOf(
   connection: unknown,
): DestinationMove | undefined {
   return connection instanceof ExtractBoundConnection
      ? connection.moves
      : undefined;
}

/**
 * How a package that is bound for extracts on the managed connection `config` has its
 * tables moved, by the settings alone: {@link destinationMoveOf} the connection that
 * it would read through. Undefined where no extract can be built.
 */
export function destinationMoveBySettings(
   config: ApiConnection,
   destinations: readonly ApiConnection[],
): DestinationMove | undefined {
   const { name, managed } = config;
   if (!name || managed !== true) return undefined;
   const destination = usableDestination(name, config, destinations);
   return (
      destination && {
         connection: name,
         destination: destination.name,
         schemas: readableBeside(
            destination,
            managedReadSchemas(config as HeldConnection),
            (config as HeldConnection).extractSchemas ?? [],
         ),
      }
   );
}

/**
 * The text that `connection` gives back for a `.sql()` source written as `sql`;
 * undefined when it moves none, and within it for a text that it refuses.
 */
export function movedTextOf(
   connection: unknown,
   sql: string,
): Promise<string | undefined> | undefined {
   return connection instanceof ExtractBoundConnection && connection.moves
      ? connection
           .moveSql(sql)
           .then((moved) => ("sql" in moved ? moved.sql : undefined))
      : undefined;
}

/**
 * The path `connection` answers each extract target at, by target, when it is
 * a package's extract-bound connection ({@link ExtractBoundConnection.qualifiedAddresses}).
 */
export function extractAddressesOf(
   connection: unknown,
): ReadonlyMap<string, string> | undefined {
   return connection instanceof ExtractBoundConnection
      ? connection.qualifiedAddresses
      : undefined;
}

/** `ExtractBoundConnection.predictedSchema` of `connection`; undefined when it is no bound one. */
export async function predictedTargetSchema(
   connection: unknown,
   path: string,
   compiled?: OwnQueryCompiled,
): Promise<{ schema: TableSourceDef } | { error: string } | undefined> {
   return connection instanceof ExtractBoundConnection
      ? connection.predictedSchema(path, compiled)
      : undefined;
}

/**
 * {@link predictedTargetSchema} for a version's saves: the job that makes them
 * compiled the target's query, so nothing compiles here. Without `compiled` the target
 * has an error in place of columns.
 */
export const targetSchemaOfJob = (
   connection: unknown,
   path: string,
   compiled: OwnQueryCompiled | undefined,
) =>
   predictedTargetSchema(
      connection,
      path,
      compiled ?? { error: "its query was not compiled with the models" },
   );

/** `ExtractBoundConnection.copiedSchema` of `connection`; undefined when it is no bound one. */
export async function copiedTargetSchema(
   connection: unknown,
   path: string,
): Promise<{ schema: TableSourceDef } | undefined> {
   return connection instanceof ExtractBoundConnection
      ? connection.copiedSchema(path)
      : undefined;
}

/** The extract binder of package config `config`, when its package has one. */
export function extractBinderOf(
   config: MalloyConfig | object | undefined,
): ExtractBinder | undefined {
   return extractRerooterOf(config) as ExtractBinder | undefined;
}

/** Read package files under `to` as under `from`: by the same extract binder, if any. */
export function carryExtractBinder(from: MalloyConfig, to: MalloyConfig): void {
   const rerooter = extractRerooterOf(from);
   if (rerooter) registerExtractRerooter(to, rerooter);
}

/**
 * `d`'s shared definitions and its own query statement, split where the
 * scan recorded the statement it appended; undefined, to translate the text
 * whole, when there is none or the text no longer ends with it. Never found by
 * searching the text, which may hold the same words inside a string.
 */
function ownTextParts(
   d: Pick<ExtractDeclaration, "compileText" | "compileQuery">,
): { definitions: string; query: string } | undefined {
   const query = d.compileQuery;
   if (query === undefined || !d.compileText.endsWith(`\n${query}`)) {
      return undefined;
   }
   return {
      definitions: d.compileText.slice(
         0,
         d.compileText.length - query.length - 1,
      ),
      query,
   };
}

/**
 * `make()`'s model, kept in `models` under `key` for the scan's later
 * compiles; dropped again if its translation fails, so the next compile
 * tries again rather than reading a failure that may have been passing.
 */
function keptModel(
   models: Map<string, ModelMaterializer>,
   key: string,
   make: () => ModelMaterializer,
): ModelMaterializer {
   const known = models.get(key);
   if (known) return known;
   const model = make();
   models.set(key, model);
   model.getModel().catch(() => {
      if (models.get(key) === model) models.delete(key);
   });
   return model;
}

const NAME = "([^\\s(),:`]+|`(?:[^`\\\\]|\\\\.)*`)";
/** `s(name is …)`, a keyword in any case. */
const PASSES = new RegExp(`\\(\\s*${NAME}\\s+is\\b`, "i");
const DECLARES = new RegExp(`[(,]\\s*${NAME}\\s*::`, "g");

/**
 * Whether the text of an extract, or of a definition it reads, passes an
 * argument (`s(cat is …)`), or two of them declare a parameter of one name,
 * whose default a source under them may read (`t(cat::string is …) is s`).
 */
function passesAnArgument(d: ExtractDeclaration): boolean {
   return declaresTwice(d) || textsOf(d).some((text) => PASSES.test(text));
}

/** Its text, and that of each definition it reads. */
function textsOf(d: ExtractDeclaration): string[] {
   return [...new Set([d.queryText, ...d.ancestors.map((a) => a.text)])];
}

/**
 * `d` for the verdicts that a version's file keeps: by its texts, and by the two that
 * are compiled of them, which a later release may make otherwise.
 * extract_live_check.spec.ts holds what {@link storedText} does to them.
 */
function comparedId(d: ExtractDeclaration): string {
   const { compileText, compileQuery = null } = { ...d, ...d.unchained };
   const live = queryExpressionOf(d) ?? null;
   return digest([
      "compared-extract",
      textKey(d),
      compileText,
      compileQuery,
      live,
   ]);
}

/** A scan that waits for its comparison is neither read nor built from. */
const notCompared = (packageName = "") =>
   new BuildPlanRefreshingError(
      `The extracts of package ${packageName} are not compared with their live queries yet. Retry shortly.`,
   );

/** `d` by its place and every text it reads. */
function textKey(d: ExtractDeclaration): string {
   return JSON.stringify([
      d.modelPath,
      d.connection,
      d.target,
      d.queryText,
      ...d.ancestors.map((a) => [a.modelPath, a.name, a.text]),
   ]);
}

/** Whether two of its texts declare a parameter of one name. */
function declaresTwice(d: ExtractDeclaration): boolean {
   const declared = textsOf(d).flatMap((text) => [
      ...new Set(
         [...text.matchAll(DECLARES)].map(([, name]) => name.replace(/`/g, "")),
      ),
   ]);
   return new Set(declared).size < declared.length;
}

/** The text that is compared as what the build of `d` stores. */
function storedText(
   d: ExtractDeclaration,
): Pick<ExtractDeclaration, "compileText" | "compileQuery"> {
   const { compileText, compileQuery } = { ...d, ...d.unchained };
   return {
      compileText: sqlAsWritten(compileText),
      ...(compileQuery !== undefined && {
         compileQuery: sqlAsWritten(compileQuery),
      }),
   };
}

/** What `work` came to, where it has settled; undefined otherwise. */
function settledValue<T>(work: Promise<T> | undefined): Promise<T | undefined> {
   return Promise.race([work, undefined]).catch(() => undefined);
}

/** `d` and each extract whose copy it reads, directly or through another. */
function withCopied(
   d: ExtractDeclaration,
   scan: ExtractScan,
): ReadonlySet<ExtractDeclaration> {
   const own = new Set([d]);
   for (const o of own) {
      for (const e of scan.declarations) {
         if (o.copies?.includes(`${e.connection}.${e.target}`.toLowerCase())) {
            own.add(e);
         }
      }
   }
   return own;
}

/** The re-roots of every extract but those of `asWritten`. */
function rerootsBut(
   asWritten: ReadonlySet<ExtractDeclaration>,
   scan: ExtractScan,
): ReadonlySet<TextEdit> {
   const out = new Set<TextEdit>();
   for (const e of scan.declarations) {
      if (asWritten.has(e)) continue;
      if (e.reroot) out.add(e.reroot);
      // The calls of a view target, each put in for its generated query.
      if (e.generatedQuery === undefined) continue;
      const name = identifier(e.generatedQuery);
      for (const edits of scan.rewrites?.values() ?? []) {
         for (const c of edits) if (c.text === name) out.add(c);
      }
   }
   return out;
}

/** Whether its copy waits for {@link ExtractBinder.liveMismatch} to have compared it. */
function waitsForLive(d: ExtractDeclaration): boolean {
   return !d.callerDependent && (!!d.namedTwice || declaresTwice(d));
}

/**
 * The sources an extract's compiled query reads with an argument other than
 * their default, by file.
 */
function argumentReadsIn(
   d: ExtractDeclaration,
   view: PreparedQueryView,
): Pick<PlannedExtract, "argumentReads"> {
   const reads = view.modelDef ? argumentReadsOf(view, view.modelDef) : [];
   if (reads.length === 0) return {};
   // Two files may each declare a source of the name.
   const placed = (source: string) => {
      const files = d.ancestors.filter((a) => a.name === source);
      return (files.length > 0 ? files : [d]).map(({ modelPath }) => ({
         source,
         modelPath,
      }));
   };
   return {
      argumentReads: reads.flatMap((r) =>
         placed(r.source).map((read) => ({
            ...read,
            arguments: r.arguments,
            within: r.within
               .map(placed)
               .flatMap((at) => (at.length === 1 ? at : [])),
         })),
      ),
   };
}

/**
 * A package's extract bindings: which targets it declares, read at each
 * compile, and the bound connection each set of targets compiles against.
 */
export class ExtractBinder {
   /** The scan the package's served models were compiled from. */
   private adopted: ExtractScan | undefined;
   private first: Promise<ExtractScan> | undefined;
   /**
    * The load's describes, by what each described ({@link describeKey}): a
    * compile check reuses them for every extract its text leaves as the
    * load read it, so it calls no origin for those.
    */
   private loadDescribes = new Map<
      string,
      Promise<GeneratedDescription | undefined>
   >();
   /** Bound connections, by managed connection object, then binding key. */
   private readonly bound = new WeakMap<
      object,
      Map<string, ExtractBoundConnection>
   >();
   /**
    * Each scan's bound connection by name, with the managed connection and
    * destination it was bound over: a query's lookup reads it, and hashes
    * nothing again, until either changes.
    */
   private readonly resolved = new WeakMap<
      ExtractScan,
      Map<
         string,
         { managed: Connection; destination: string; bound: Connection }
      >
   >();

   constructor(
      private readonly pkg: ExtractPackage,
      private readonly env: ExtractEnvironment,
      /** The package's connections with no binding: the environment's and its sandbox. */
      private readonly openConnection: (name?: string) => Promise<Connection>,
      private readonly predictor: ExtractColumnPredictor = malloyTypePredictor,
   ) {
      for (const [address, findings] of Object.entries(
         env.lastOriginFindings ?? {},
      )) {
         this.originFindings.set(address, findings);
      }
      this.describesOnLoad = env.lastOriginFindings === undefined;
   }

   /** What the last check found of each extract's origin, by address, read per statement. */
   private readonly originFindings = new Map<
      string,
      readonly ExtractRefusal[]
   >();
   /** The addresses whose origin the last check could not read. */
   private readonly originsNotRead = new Set<string>();
   /**
    * Whether a compile of the package describes its extracts at their
    * origins: until a check of a version holds what they are
    * ({@link holdOriginFindings}).
    */
   private describesOnLoad: boolean;

   /**
    * Describe each extract at its origin now (docs/extracts.md,
    * "Findings"), changing nothing served: {@link holdOriginFindings}
    * installs what it found. Undefined when the package declares none.
    * Rejects once `limitMs` pass, so a catalog or an origin that accepts
    * and never answers holds up no caller: `packageLoad.jobTimeoutMs`, or
    * the describes' own timeouts together when they are longer.
    * With `startsNoWarehouse`, an extract whose origin's describe could start
    * one is left out, so it keeps what is held of it.
    */
   async describeOrigins(
      limitMs?: number,
      { startsNoWarehouse = false } = {},
   ): Promise<OriginCheck | undefined> {
      const scan = await this.current();
      const extracts = scan.declarations.length;
      if (extracts === 0) return undefined;
      const limit =
         limitMs ??
         Math.max(
            settings.get("packageLoad.jobTimeoutMs"),
            Math.ceil(extracts / LOAD_DESCRIBE_CONCURRENCY) *
               DEFAULT_DESCRIBE_TIMEOUT_MS,
         );
      const { findings, memo } = await new DescribeDeadline(limit).bound(
         "the package's extracts",
         inOneOperation(() => this.describeScan(scan, startsNoWarehouse)),
      );
      // A compile check describes again only what its text changes. Kept
      // here, so a describe that ends past its limit replaces no newer one's.
      this.loadDescribes = startsNoWarehouse
         ? new Map([...this.loadDescribes, ...memo])
         : memo;
      return { findings };
   }

   /** Whether describing `d` can start a warehouse. */
   private async mayStartWarehouse(d: ExtractDeclaration): Promise<boolean> {
      const dialects = await Promise.all(
         d.readsConnections.map((name) =>
            this.base(name).then(
               ({ dialectName }) => dialectName,
               () => undefined,
            ),
         ),
      );
      return dialects.some(
         (dialect) =>
            dialect !== undefined && DESCRIBE_STARTS_WAREHOUSE.has(dialect),
      );
   }

   private async describeScan(
      scan: ExtractScan,
      startsNoWarehouse: boolean,
   ): Promise<OriginCheck & Pick<Describes, "memo">> {
      const describes: Describes = {
         whatIf: false,
         memo: new Map(),
         opened: new Map(),
      };
      const left = new Set<ExtractDeclaration>();
      if (startsNoWarehouse) {
         for (const d of scan.declarations) {
            if (await this.mayStartWarehouse(d)) left.add(d);
         }
      }
      const found = await this.describeHandWritten(
         scan,
         describes,
         scan.declarations.filter((d) => !left.has(d)),
      );
      const findings = new Map<string, readonly ExtractRefusal[]>();
      const yielder = createEventLoopYielder();
      for (const bound of (await this.boundConnections(scan)).values()) {
         for (const { declaration, address } of bound.addressed) {
            await yielder.maybeYield();
            if (left.has(declaration)) continue;
            const described = found.get(declaration)?.originFindings ?? [];
            const encoding =
               described.length === 0
                  ? await this.encodingFinding(declaration, scan)
                  : undefined;
            findings.set(address, encoding ? [encoding] : described);
         }
      }
      return { findings, memo: describes.memo };
   }

   /**
    * Why `d`'s string watermark cannot bound its rows on its origin's
    * encoding ({@link incrementalRefusal}), which no describe reads.
    */
   private async encodingFinding(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<ExtractRefusal | undefined> {
      if (!d.incrementalBuild) return undefined;
      try {
         const compiled = await this.compile(d, scan);
         const columns = fieldColumns(compiled.fields);
         if (!hasStringWatermark(d, columns)) return undefined;
         const connection = compiled.connectionName;
         const origin = await this.base(connection);
         return incrementalRefusal(
            d,
            columns,
            connection,
            origin.dialectName,
            await this.originEncoding(connection),
         );
      } catch {
         // Its describe read the origin: what stops this compile is not
         // the origin's state.
         return undefined;
      }
   }

   /** Postgres's server_encoding: COLLATE "C" orders by code point only under UTF8. Unread, a string watermark is refused. */
   private async originEncoding(
      connection: string,
   ): Promise<string | undefined> {
      const base = await this.base(connection).catch(() => undefined);
      if (!base || base.dialectName !== "postgres") return undefined;
      // Wrapped as Malloy's Postgres connection reads every result: one
      // JSON `row` per row, which it unwraps.
      const result = await runSQLBounded(
         base,
         "SELECT row_to_json(x) AS row FROM (SELECT current_setting('server_encoding') AS e) x",
      ).catch(() => undefined);
      const first = result?.rows?.[0] as
         | { e?: unknown; row?: { e?: unknown } }
         | undefined;
      const e = first?.e ?? first?.row?.e;
      return typeof e === "string" ? e : "unknown";
   }

   /**
    * Serve by what `check` found: a finding refuses its extract, or warns
    * over a bound generation, from the next statement. An origin that could
    * not be read keeps the finding an earlier check reached. The package's
    * later compiles describe nothing.
    */
   holdOriginFindings(check: OriginCheck): void {
      this.describesOnLoad = false;
      this.originsNotRead.clear();
      for (const [address, findings] of check.findings) {
         if (originUnread(findings)) {
            this.originsNotRead.add(address);
            if (this.originFindings.get(address)?.length) continue;
         } else if (findings.length === 0) {
            for (const { bound } of this.servedConnections()) {
               if (bound instanceof ExtractBoundConnection) {
                  bound.originDescribed(address);
               }
            }
         }
         this.originFindings.set(address, findings);
      }
   }

   /** The connections the served scan bound, as statements look them up. */
   private servedConnections(): { bound: Connection }[] {
      const byName = this.adopted ? this.resolved.get(this.adopted) : undefined;
      return [...(byName?.values() ?? [])];
   }

   /** What the checks so far found, by address: never that an origin could not be read, which says nothing of it. */
   originFindingsByAddress(): Record<string, ExtractRefusal[]> {
      return Object.fromEntries(
         [...this.originFindings]
            .filter(([, findings]) => !originUnread(findings))
            .map(([address, findings]) => [address, [...findings]]),
      );
   }

   /** Whether the package declares extracts, or its declarations cannot be read now. */
   async declaresExtracts(): Promise<boolean> {
      return this.current().then(
         ({ declarations }) => declarations.length > 0,
         () => true,
      );
   }

   /** Whether the last check left an origin unread. */
   originsUnread(): boolean {
      return this.originsNotRead.size > 0;
   }

   /** The package's bound extract entries, once it sets them. */
   private boundEntries: (() => readonly ExtractManifestEntry[]) | undefined;

   /**
    * Connection `name`, unbound. Inside a compile check, each is opened once
    * and within the check's limit (WHAT_IF_DESCRIBE_TIMEOUT_MS from its
    * first open), so a connection that never opens fails as an outage, read
    * as unreachable, and never holds the check past it.
    */
   private async base(name?: string): Promise<Connection> {
      const key = name ?? "duckdb";
      try {
         const connection = await this.opened(name);
         this.unopened.delete(key);
         return connection;
      } catch (error) {
         // One that the settings do not name is no outage.
         const isUnnamed =
            error instanceof UnconfiguredConnectionError ||
            error instanceof ConnectionNotFoundError;
         if (!isUnnamed) this.unopened.set(key, error);
         throw error;
      }
   }

   /** The connections whose last lookup failed, with why. */
   private readonly unopened = new Map<string, unknown>();
   /** Those of them that may have kept an extract's query from compiling for its texts. */
   private readonly textsLack = new Map<string, unknown>();

   /** Notes, for a query that did not compile, whether that may be for want of a connection. */
   private noteTextsLack(): void {
      for (const [name, error] of this.unopened) {
         this.textsLack.set(name, error);
      }
   }

   /**
    * The connections that did not open while {@link rerootedTexts} compiled the extracts'
    * queries, with why. Those texts may then be plainer than they are with them.
    */
   awayFromTexts(): ReadonlyMap<string, unknown> {
      return this.textsLack;
   }

   private opened(name?: string): Promise<Connection> {
      const opens = checkOpens.getStore();
      if (!opens) {
         return openedInTime(name ?? "duckdb", () => this.openConnection(name));
      }
      const key = name ?? "";
      let open = opens.get(key);
      if (!open) {
         open = new DescribeDeadline(WHAT_IF_DESCRIBE_TIMEOUT_MS).bound(
            name ?? "duckdb",
            this.openConnection(name),
         );
         open.catch(() => undefined);
         opens.set(key, open);
      }
      return open;
   }

   /**
    * The manifest entries that name an extract's generation: the ones the
    * current query pinned (`withPinnedExtracts`, extract_pin.ts), else the package's
    * bound entries, else, before the package sets them, those of the
    * manifest this load will bind.
    */
   private manifestEntries(): readonly ExtractManifestEntry[] {
      if (!this.boundEntries) return this.entriesAtLoad;
      return pinnedExtractEntries() ?? this.boundEntries();
   }

   /**
    * The entries of the manifest this load will bind
    * (`ExtractEnvironment.entriesAtLoad`), read by the first scan: what a
    * statement's load verdict reads until the
    * package sets its own bound entries, so a restart reads a bound
    * generation, never its origin.
    */
   private entriesAtLoad: readonly ExtractManifestEntry[] = [];

   /**
    * Each pattern's files as this package load read them
    * ({@link packageFiles}), by the pattern as written.
    */
   private readonly loadFiles = new Map<
      string,
      ReturnType<typeof packageFilesIdentity>
   >();

   /** The package-relative files {@link loadFiles} named by content. */
   private readonly hashed = new Set<string>();

   /**
    * The package files `relative` names, by content, read once per package
    * load: the build plan is derived only at a load, so every later compile
    * of this load (a run's commit recompiling over its tables, a plan
    * refresh) hashes what the plan hashed, and serving and builds agree on
    * the extract's address. An edited file is read by the next package
    * load (a reload; watch mode reloads on it, {@link hashedFiles}), which
    * derives the plan again. A read that fails is not kept.
    */
   private packageFiles(
      relative: string,
   ): ReturnType<typeof packageFilesIdentity> {
      let found = this.loadFiles.get(relative);
      if (!found) {
         found = packageFilesIdentity(
            nodePath.resolve(this.pkg.packagePath),
            relative,
         );
         this.loadFiles.set(relative, found);
         found.then(
            (named) => {
               if (!("identity" in named)) return;
               const files = JSON.parse(named.identity) as [string][];
               for (const [file] of files) this.hashed.add(file);
            },
            () => this.loadFiles.delete(relative),
         );
      }
      return found;
   }

   /**
    * The package files, package-relative, whose content this load's
    * extract addresses hash: an edit to one changes what the package
    * serves only through a package reload.
    */
   hashedFiles(): readonly string[] {
      return [...this.hashed];
   }

   /**
    * The first of `patterns` (an extract's `packageFiles`) whose files are
    * not, now, the files this load hashed into its address, or undefined
    * when each still is: a build that read them since an edit wrote rows
    * its address does not name. Each file's hash is cached while its real
    * path, inode, change time, modification time and size hold, so an
    * unchanged file is not read again, and a same-size edit within one
    * coarse timestamp tick can be missed. A file that cannot be read again
    * (removed while it is read, or unreadable now) is a change, named by
    * its pattern: the filesystem's error, which carries an absolute path,
    * never reaches the caller.
    */
   async packageFilesChanged(
      patterns: readonly string[],
      /** Test seam: how a pattern's files are named now. */
      identify: typeof packageFilesIdentity = packageFilesIdentity,
   ): Promise<string | undefined> {
      for (const pattern of patterns) {
         let pinned: Awaited<ReturnType<typeof packageFilesIdentity>>;
         let now: Awaited<ReturnType<typeof packageFilesIdentity>>;
         try {
            pinned = await this.packageFiles(pattern);
            now = await identify(
               nodePath.resolve(this.pkg.packagePath),
               pattern,
            );
         } catch (error) {
            if (isFsError(error)) return pattern;
            throw error;
         }
         if (JSON.stringify(pinned) !== JSON.stringify(now)) return pattern;
      }
      return undefined;
   }

   /** The environment's connections as configured now: an edited one is another object. */
   configuredConnections(): readonly ApiConnection[] {
      return [...(this.env.connections?.() ?? [])];
   }

   /**
    * The first connection of `readsFrom` (an extract's) that does not lead,
    * now, to what it led to when the extract was named, or undefined when
    * each still does.
    */
   async connectionChanged(readsFrom: ReadsFrom): Promise<string | undefined> {
      for (const [name, was] of Object.entries(readsFrom)) {
         const looked = await this.connectionConfig(name);
         const now =
            "unknown" in looked ? null : identityOrNull(name, looked.config);
         if (now !== was) return name;
      }
      return undefined;
   }

   /**
    * Whether `relative`, a package-relative path, is a file this load's
    * extracts read by content: one it hashed, or one a pattern it read
    * matches (a file added under `data/*.csv`, or one that was missing),
    * so watch mode reloads the package for it.
    */
   readsFile(relative: string): boolean {
      if (this.hashed.has(relative)) return true;
      for (const pattern of this.loadFiles.keys()) {
         if (globRe(pattern).test(relative)) return true;
      }
      return false;
   }

   /** Each declaration's describe notices, by its file and line. */
   private readonly noticed = new Map<
      string,
      { declaration: ExtractDeclaration; notices: ExtractNotice[] }
   >();

   /** Each declaration's origin-state finding its bound generation outlasts. */
   private readonly outlastedBy = new Map<
      string,
      { declaration: ExtractDeclaration; finding: ExtractRefusal }
   >();

   /** Whether the last plan found something of an origin that a bound generation outlasts. */
   get outlastsFinding(): boolean {
      return this.outlastedBy.size > 0;
   }

   private outlast(d: ExtractDeclaration, finding?: ExtractRefusal): void {
      const key = `${d.modelPath}\u0000${d.at.line}`;
      if (finding) this.outlastedBy.set(key, { declaration: d, finding });
      else this.outlastedBy.delete(key);
   }

   private notice(d: ExtractDeclaration, notices: ExtractNotice[]): void {
      const key = `${d.modelPath}\u0000${d.at.line}`;
      if (notices.length === 0) this.noticed.delete(key);
      else this.noticed.set(key, { declaration: d, notices });
   }

   /**
    * The describe's notices on the served declarations' columns, each a
    * `warn` package load warning line (docs/extracts.md, "Findings"):
    * `<file>:<line>: [<code>] <message>: <why>`, 1-based.
    */
   noticeWarnings(): {
      code: string;
      modelPath: string;
      subject: string;
      message: string;
   }[] {
      const served = new Set(
         (this.adopted?.declarations ?? []).map(
            (d) => `${d.modelPath}\u0000${d.at.line}`,
         ),
      );
      const out: {
         code: string;
         modelPath: string;
         subject: string;
         message: string;
      }[] = [];
      for (const [key, { declaration: d, finding }] of this.outlastedBy) {
         if (!served.has(key)) continue;
         out.push({
            code: finding.code,
            modelPath: d.modelPath,
            subject: d.queryName,
            message: `${d.modelPath}:${d.at.line + 1}: ${(originStateVerdict(finding, true) as { warning: string }).warning}`,
         });
      }
      for (const [key, { declaration: d, notices }] of this.noticed) {
         if (!served.has(key)) continue;
         for (const n of notices) {
            out.push({
               code: n.code,
               modelPath: d.modelPath,
               subject: d.queryName,
               message: `${d.modelPath}:${d.at.line + 1}: [${n.code}] ${n.message}: ${n.why}`,
            });
         }
      }
      out.push(...this.filtersOutputWarnings());
      return out;
   }

   /**
    * `text` naming no physical extract table ({@link scrubPhysicalNames}):
    * this package's extracts, as the served scan bound them, by their
    * targets, and any other package's by no name.
    */
   scrubbed(text: string): string {
      const byName = this.adopted ? this.resolved.get(this.adopted) : undefined;
      return scrubPhysicalNames(
         text,
         [...(byName?.values() ?? [])].flatMap(({ bound }) =>
            bound instanceof ExtractBoundConnection ? bound.targetNames : [],
         ),
      );
   }

   /**
    * The addresses this package's extracts are bound at, as the served scan
    * bound them, lower case: what its readers compile to.
    */
   ownAddresses(): ReadonlySet<string> {
      const byName = this.adopted ? this.resolved.get(this.adopted) : undefined;
      return new Set(
         [...(byName?.values() ?? [])].flatMap(({ bound }) =>
            bound instanceof ExtractBoundConnection ? [...bound.addresses] : [],
         ),
      );
   }

   /** Whether a read of `path` on `connection` is of one of this package's extracts, at its address. */
   answersAt(connection: string, path: string): boolean {
      const byName = this.adopted ? this.resolved.get(this.adopted) : undefined;
      return [...(byName?.values() ?? [])].some(
         ({ bound }) =>
            bound instanceof ExtractBoundConnection &&
            bound.name === connection &&
            [...bound.qualifiedAddresses.values()].includes(path.toLowerCase()),
      );
   }

   /**
    * The served scan's view targets: what a query's call of a view is
    * re-rooted on (extract_reroot_query.ts). Empty before a scan is served.
    */
   viewTargets(): ViewTarget[] {
      // Under a compile's what-if, the targets its own text declares.
      const scoped = whatIf.getStore();
      const scan =
         (scoped?.binder === this ? scoped.scan : undefined) ?? this.adopted;
      return (scan?.declarations ?? [])
         .filter(
            (d) =>
               d.targetKind === "view" &&
               d.generatedQuery &&
               d.sourceAt &&
               d.viewAt,
         )
         .map((d) => {
            // The URL the package's compile names the file by.
            const url = compileURL(d.modelPath).href;
            return {
               sourceName: d.sourceName!,
               viewName: d.viewName!,
               declared: `${d.connection}.${d.target}`,
               generatedQuery: d.generatedQuery!,
               sourceAt: { ...d.sourceAt!, url },
               viewAt: { ...d.viewAt!, url },
               modelPath: d.modelPath,
            };
         });
   }

   /**
    * Each named query target's drill metadata as live gives it: read where
    * its re-root is written ({@link copyReroot}).
    */
   private readonly liveCalls = new WeakMap<ExtractDeclaration, LiveCall>();

   /**
    * The translations `scan`'s compiles share in the current binder
    * operation ({@link translationScope}): one translation per text for the
    * operation, so a large source shared by many extracts, which is in every
    * extract's own text, is translated once for all of their compiles. Outside
    * an operation, a holder of its own: nothing is shared or kept.
    */
   private translationsOf(scan: ExtractScan): ScanTranslations {
      const scope = translationScope.getStore();
      let held = scope?.open ? scope.scans.get(scan) : undefined;
      if (!held) {
         held = { ownText: new Map() };
         if (scope?.open) scope.scans.set(scan, held);
      }
      return held;
   }

   /** The shared translations whose translation finished: the ones a prediction may read. */
   private readonly translated = new WeakSet<ModelMaterializer>();

   /**
    * `d`'s model, compiled from its own text under `scan`'s connections and
    * shared with every compile of that text in the scan. Its text is its
    * flags and the definitions its query reaches, then its query statement
    * (`compileQuery`): extracts over one source share everything before that
    * statement, so it is translated once and each extract's query extends it.
    * Extending a model with a statement compiles the same model as translating
    * the text with the statement in place. Under a prediction, never a shared
    * translation still running ({@link predictionModel}): waiting on one that
    * waits on this prediction would never settle, where a compile of its own
    * fails "reads its own target".
    */
   private ownTextModel(
      d: Pick<ExtractDeclaration, "compileText" | "compileQuery">,
      scan: ExtractScan,
   ): ModelMaterializer {
      if (predictingNow.getStore()) return this.predictionModel(d, scan);
      const split = ownTextParts(d);
      return keptModel(this.translationsOf(scan).ownText, d.compileText, () =>
         split
            ? this.sharedDefinitions(split.definitions, scan).extendModel(
                 split.query,
              )
            : this.ownTextRuntime(scan).loadModel(d.compileText),
      );
   }

   /** The definitions extracts share, translated once per operation for each of them to extend. */
   private sharedDefinitions(
      definitions: string,
      scan: ExtractScan,
   ): ModelMaterializer {
      return keptModel(this.translationsOf(scan).ownText, definitions, () => {
         const model = this.ownTextRuntime(scan).loadModel(definitions);
         model.getModel().then(
            () => this.translated.add(model),
            () => undefined,
         );
         return model;
      });
   }

   /**
    * `d`'s model for a compile under a prediction, which must never wait on a
    * shared translation still running: that translation may be waiting on
    * this very prediction (it reads the target being predicted, directly or
    * through another extract), and neither would settle. So it extends the
    * shared definitions only once their translation has finished (the scan
    * translates them before its predictions, {@link translateSharedDefinitions}),
    * and otherwise compiles on its own, which refuses a query that reads its
    * own target as before.
    */
   private predictionModel(
      d: Pick<ExtractDeclaration, "compileText" | "compileQuery">,
      scan: ExtractScan,
   ): ModelMaterializer {
      const split = ownTextParts(d);
      const scope = translationScope.getStore();
      const shared =
         split && scope?.open
            ? scope.scans.get(scan)?.ownText.get(split.definitions)
            : undefined;
      return split && shared && this.translated.has(shared)
         ? shared.extendModel(split.query)
         : this.ownTextRuntime(scan).loadModel(d.compileText);
   }

   /** A runtime for compiling an extract's own text under `scan`'s connections: an import is refused. */
   private ownTextRuntime(scan: ExtractScan): Runtime {
      return ownTextRuntime(this.compileConnections(scan));
   }

   /** Each scan's declarations' shapes, by declaration (extract_target_shape.ts). */
   private readonly shapes = new WeakMap<
      ExtractScan,
      Map<ExtractDeclaration, ExtractQueryShape | undefined>
   >();

   /**
    * Read what each of `scan`'s extract queries' copies hold, from each
    * query compiled on its own: once per scan, at the compile that binds it.
    * A query that does not compile has no shape, and every check that reads
    * one fails closed.
    */
   private async readShapes(scan: ExtractScan): Promise<void> {
      if (this.shapes.has(scan)) return;
      const byDeclaration = new Map<
         ExtractDeclaration,
         ExtractQueryShape | undefined
      >();
      this.shapes.set(scan, byDeclaration);
      // An unchanged declaration's shape is the served scan's.
      const served = this.adopted ? this.shapes.get(this.adopted) : undefined;
      const yielder = createEventLoopYielder();
      for (const d of scan.declarations) {
         await yielder.maybeYield();
         const same = [...(served?.keys() ?? [])].find(
            (o) =>
               o.modelPath === d.modelPath &&
               o.queryName === d.queryName &&
               o.compileText === d.compileText,
         );
         if (same && served?.get(same)) {
            byDeclaration.set(d, served.get(same));
            continue;
         }
         try {
            const model = await this.ownTextModel(d, scan).getModel();
            const def = (modelDefOf(model).contents as Record<string, unknown>)[
               d.compileQueryName
            ];
            byDeclaration.set(
               d,
               def && typeof def === "object"
                  ? extractQueryShape(
                       def as Record<string, unknown>,
                       modelDefOf(model),
                    )
                  : undefined,
            );
         } catch {
            byDeclaration.set(d, undefined);
         }
      }
   }

   /**
    * Fail the load for a model-level refinement of a named query or view
    * target that does not compile against its copy's outputs
    * (`extract-refined`), before the package's compile would fail on the
    * re-rooted text in names no author wrote. Its message names the
    * target. A target whose shape could not be read is left to the
    * package's compile. The where: rule is the compiled model's
    * (extract_query_checks.ts, `extractRefinedLines`).
    */
   private async assertModelRefinements(scan: ExtractScan): Promise<void> {
      const shapes = this.shapes.get(scan);
      const findings: ExtractFinding[] = [];
      for (const r of scan.modelRefinements ?? []) {
         const d = r.declaration;
         const shape = shapes?.get(d);
         if (!shape) continue;
         const needs = await this.refinementCompileProblem(
            scan,
            d,
            shape,
            r.refinements,
         );
         if (needs === undefined) continue;
         findings.push({
            code: "extract-refined",
            modelPath: r.modelPath,
            line: r.line,
            message: `${r.name} refines ${d.connection}.${d.target}, an extract's target, and does not compile against its stored copy: ${needs}`,
            into: intoOf(d),
         });
      }
      if (findings.length > 0) throw new ExtractDeclarationError(findings);
   }

   /**
    * Why `refinements` (each as the author wrote it, innermost first) do
    * not compile against `d`'s copy, whose outputs `shape` names, in the
    * target's names; undefined when they do.
    */
   private async refinementCompileProblem(
      scan: ExtractScan,
      d: ExtractDeclaration,
      shape: ExtractQueryShape,
      refinements: readonly string[],
   ): Promise<string | undefined> {
      const copy = "__publisher_extract_check_copy";
      const refined = "__publisher_extract_check";
      const text = [
         // malloy-text: the declaration's own connection and target, each an identifier (extract-into-invalid), and its outputs by quoted name
         `query: ${copy} is ${d.connection}.table('${d.target}') -> { select: ${shape.outputs.map((o) => identifier(o)).join(", ")} }`,
         // malloy-text: the author's own refinements, as written
         `query: ${refined} is ${copy}${refinements.map((t) => ` + ${t}`).join("")}`,
      ].join("\n");
      const runtime = new Runtime({
         urlReader: {
            readURL: async () => {
               throw new Error("a refinement check compiles from its own text");
            },
         },
         connections: this.compileConnections(scan),
      });
      try {
         await runtime.loadModel(text).getModel();
         return undefined;
      } catch (error) {
         const problem = (
            error as { problems?: { message?: string; severity?: string }[] }
         ).problems?.find((p) => p.severity === "error")?.message;
         return (problem ?? "its refinement does not compile")
            .replaceAll(refined, targetLabel(d))
            .replaceAll(copy, targetLabel(d))
            .trim();
      }
   }

   /** The served scan, or a running what-if's. */
   private scopedScan(): ExtractScan | undefined {
      const scoped = whatIf.getStore();
      return (
         (scoped?.binder === this ? scoped.scan : undefined) ?? this.adopted
      );
   }

   /**
    * The served scan's targets as a query's checks read them
    * (extract_query_checks.ts): each with its target form, where a call of
    * it is, and its copy's shape. Empty before a scan is served.
    */
   queryTargets(): ExtractQueryTarget[] {
      const scan = this.scopedScan();
      if (!scan) return [];
      const shapes = this.shapes.get(scan);
      const byName = this.adopted ? this.resolved.get(this.adopted) : undefined;
      return scan.declarations.map((d) => {
         const shape = shapes?.get(d);
         const address = extractAddressesOf(
            byName?.get(d.connection)?.bound,
         )?.get(d.target.toLowerCase());
         return {
            declaredBy: {
               target: `${d.connection}.${d.target}`,
               ...extractTargetForm(d),
            },
            connection: d.connection,
            table: d.target.toLowerCase(),
            kind: d.targetKind,
            ...(shape ? { shape } : {}),
            ...(address !== undefined && { address }),
            ...(this.liveCalls.has(d)
               ? { liveCall: this.liveCalls.get(d) }
               : {}),
         };
      });
   }

   /**
    * The served scan's `extract-refinement-filters-output` warnings: each
    * named query or view target whose own stages use a construct a
    * refinement's `where:` runs after on the copy where live it runs before
    * (docs/extracts.md, "Refinements"), as the `warn` line form,
    * `<file>:<line>: [extract-refinement-filters-output] <message>`, 1-based.
    */
   private filtersOutputWarnings(): {
      code: string;
      modelPath: string;
      subject: string;
      message: string;
   }[] {
      const scan = this.adopted;
      const shapes = scan ? this.shapes.get(scan) : undefined;
      if (!scan || !shapes) return [];
      const out: {
         code: string;
         modelPath: string;
         subject: string;
         message: string;
      }[] = [];
      for (const d of scan.declarations) {
         if (d.targetKind === "source") continue;
         const shape = shapes.get(d);
         if (!shape || shape.filtersOutput.length === 0) continue;
         const constructs = shape.filtersOutput;
         const listed =
            constructs.length === 1
               ? constructs[0]
               : `${constructs.slice(0, -1).join(", ")} and ${constructs.at(-1)}`;
         const what =
            d.targetKind === "view"
               ? `view ${d.sourceName}.${d.viewName}`
               : `query ${d.queryName}`;
         const source =
            d.targetKind === "view" ? (d.sourceName ?? shape.head) : shape.head;
         out.push({
            code: "extract-refinement-filters-output",
            modelPath: d.modelPath,
            subject: d.queryName,
            message: `${d.modelPath}:${d.at.line + 1}: [extract-refinement-filters-output] ${what} uses ${listed}: a refinement of it filters the stored output, not ${source}'s rows, so it can answer differently from live.`,
         });
      }
      return out;
   }

   /**
    * Whether `name` (a compiled table source's `<connection>:<path>`) is a
    * target the served scan binds: `<target>`, `main.<target>` or
    * `<connection>.main.<target>`, as `.table()` names one.
    */
   isTargetTable(name: string): boolean {
      const colon = name.indexOf(":");
      if (colon < 0) return false;
      const connection = name.slice(0, colon);
      const table = extractTargetTableOf(
         connection,
         name
            .slice(colon + 1)
            .split(".")
            .map((p) => p.replace(/^"|"$/g, ""))
            .join("."),
      );
      if (table === undefined) return false;
      return (this.adopted?.declarations ?? []).some(
         (d) => d.connection === connection && d.target.toLowerCase() === table,
      );
   }

   /**
    * `text` (package file `modelPath`, as a compile on this thread reads it)
    * with its extract targets re-rooted, as the load pool compiles it: under
    * a what-if's scan when one is running, else the served one. Fails
    * closed rather than compile live: text holding an extract note
    * ({@link declaresExtract}) in a file the scan never read throws
    * {@link ExtractUnboundError}; text of a file the scan re-roots, or one
    * holding a note, that is not the text the scan read throws
    * {@link ExtractRerootTextChangedError}. Other text is returned as it is.
    */
   async rerootedText(modelPath: string, text: string): Promise<string> {
      const scoped = whatIf.getStore();
      const scan =
         (scoped?.binder === this ? scoped.scan : undefined) ??
         (await this.current().catch(() => undefined));
      const rewrites = scan?.rewrites?.get(modelPath);
      if (scan && scan.texts?.get(modelPath) === text) {
         return this.rerootedOnce(scan, modelPath, text);
      }
      // A file whose storage= declarations the scan rewrote: its text on
      // disk compiles as the rewritten text the scan read.
      const scannedFrom = scan?.originals?.get(modelPath);
      if (scan && scannedFrom !== undefined && scannedFrom === text) {
         return this.rerootedOnce(scan, modelPath, scan.texts!.get(modelPath)!);
      }
      if (
         !rewrites?.length &&
         scannedFrom === undefined &&
         !declaresExtract(text)
      ) {
         return text;
      }
      // Already this file's re-rooted text, as this thread compiled it,
      // with source-level #@ notes blanked (a variant's copy of it, or its
      // blanked overlay, read back through the re-rooting reader): as it is.
      const scanned = scan?.texts?.get(modelPath);
      // A file the scan never read: a declaration it missed, not an edit.
      if (scanned === undefined && !rewrites?.length) {
         // Text that does not parse never compiles: its errors are the answer.
         if (hasSyntaxError(text)) return text;
         throw new ExtractUnboundError(modelPath);
      }
      if (scan && scanned !== undefined) {
         const rerooted = await this.rerootedOnce(scan, modelPath, scanned);
         if (sameButBlankedNotes(text, rerooted)) return text;
      }
      throw new ExtractRerootTextChangedError(modelPath);
   }

   /** Each scan's re-rooted text of each file, as {@link rerootedText} gives it. */
   private readonly rerooted = new WeakMap<
      ExtractScan,
      Map<string, Promise<string>>
   >();

   /** `text`, `modelPath`'s text as `scan` read it, re-rooted once per scan. */
   private rerootedOnce(
      scan: ExtractScan,
      modelPath: string,
      text: string,
   ): Promise<string> {
      let byPath = this.rerooted.get(scan);
      if (!byPath) {
         byPath = new Map();
         this.rerooted.set(scan, byPath);
      }
      let found = byPath.get(modelPath);
      if (!found) {
         const rewrites = scan.rewrites?.get(modelPath);
         found =
            rewrites?.length || scan.originals?.has(modelPath)
               ? this.rerootedFiles({
                    ...scan,
                    rewrites: new Map([[modelPath, rewrites ?? []]]),
                    originals: new Map(
                       [...(scan.originals ?? [])].filter(
                          ([p]) => p === modelPath,
                       ),
                    ),
                 }).then((files) => files[0]?.source ?? text)
               : Promise.resolve(text);
         byPath.set(modelPath, found);
         found.catch(() => byPath!.delete(modelPath));
      }
      return found;
   }

   /**
    * The stored sources over extract readers (`extract_reader_stored`) the
    * scan a plan on this thread compiles under found: a what-if's own when
    * one is running, else the current one. Throws when the package's
    * declarations cannot be read, so no plan builds a reader's table.
    */
   async readerStored(): Promise<NonNullable<ExtractScan["readerStored"]>> {
      const scoped = whatIf.getStore();
      const scan =
         (scoped?.binder === this ? scoped.scan : undefined) ??
         (await this.current());
      return scan.readerStored ?? [];
   }

   /**
    * Each file the served scan re-roots, by package-relative path, as
    * {@link rerootedText} gives its text on disk.
    */
   async rerootedTexts(): Promise<ReadonlyMap<string, string>> {
      const scan = await this.current();
      let texts = this.rerootedTextsOf.get(scan);
      if (!texts) {
         const make = () => this.makeTexts(scan);
         const waits = schemaWaits.getStore() ?? this.waitsOf.get(scan);
         texts = waits ? schemaWaits.run(waits, make) : make();
         this.rerootedTextsOf.set(scan, texts);
         texts.catch(() => this.rerootedTextsOf.delete(scan));
      }
      return texts;
   }

   /**
    * Every re-rooted file of the scan at once: each declaration's re-root
    * compiled once, not once per file.
    */
   private async makeTexts(
      scan: ExtractScan,
   ): Promise<ReadonlyMap<string, string>> {
      const files = await this.rerootedFiles(scan);
      return new Map(files.map((f) => [f.modelPath, f.source]));
   }

   /**
    * {@link rerootedTexts} for a plan, which has its own limit for them: kept
    * once made, so that nothing else waits for ones that never are.
    */
   private async textsForPlan(scan: ExtractScan): Promise<void> {
      if (this.rerootedTextsOf.has(scan)) {
         await this.rerootedTextsOf.get(scan);
         return;
      }
      const texts = await this.makeTexts(scan);
      this.rerootedTextsOf.set(scan, Promise.resolve(texts));
   }

   /** Each extract's own query, for the job that compiles it off this thread. */
   async ownQueries(): Promise<ExtractOwnQueries> {
      const places = new Map<string, number>();
      const placed = (
         text: Pick<ExtractDeclaration, "compileText" | "compileQuery">,
      ) => {
         const parts = ownTextParts(text);
         if (parts && !places.has(parts.definitions)) {
            places.set(parts.definitions, places.size);
         }
         return {
            text: parts?.query ?? text.compileText,
            ...(parts && { follows: places.get(parts.definitions)! }),
         };
      };
      const comparedOf = (d: ExtractDeclaration): ComparedQuery | undefined => {
         const expression = queryExpressionOf(d);
         if (d.callerDependent || expression === undefined) return undefined;
         return {
            id: comparedId(d),
            modelPath: d.modelPath,
            expression,
            ...placed(storedText(d)),
            declared: {
               queryName: d.queryName,
               ...(d.namedTwice && { namedTwice: d.namedTwice }),
            },
         };
      };
      const queries = (await this.current()).declarations.map((d) => {
         const compared = this.env.comparedLater && comparedOf(d);
         return {
            connection: d.connection,
            target: d.target.toLowerCase(),
            ...placed(d),
            name: d.compileQueryName,
            ...(compared && { compared }),
         };
      });
      return { definitions: [...places.keys()], queries };
   }

   /** The generated queries that those texts name, with the views they stand for. */
   async viewsReRooted(): Promise<ReRootedView[]> {
      return viewsReRooted(await this.current());
   }

   /** Each scan's {@link rerootedTexts}, read once per scan. */
   private readonly rerootedTextsOf = new WeakMap<
      ExtractScan,
      Promise<ReadonlyMap<string, string>>
   >();

   /** Read the bound manifest's extract entries through `read`. */
   setManifestEntries(read: () => readonly ExtractManifestEntry[]): void {
      this.boundEntries = read;
   }

   /** The version whose builds' places are kept, read when they are asked for. */
   private boundVersion: (() => string | undefined) | undefined;

   /** Keep where the builds bound from now on are, for the version `read` answers. */
   keepPlacesFor(read: () => string | undefined): void {
      this.boundVersion = read;
   }

   /** Where the version's bound builds are; undefined where none is kept. */
   places(): ExtractPlaces | undefined {
      return this.boundVersion
         ? this.env.placesOf?.(this.pkg.packageName, this.boundVersion())
         : undefined;
   }

   /**
    * `entries` are being bound: keep, of each build not bound before, that it
    * is where its destination is now. In one step with the bind, so a move
    * lands either before both or after both. Then, behind the bind, read each
    * new build's commit, whose id tells it from another server's. A catalog
    * that does not answer fails no bind: the next read of the build keeps the
    * id.
    */
   entriesBound(entries: readonly ExtractManifestEntry[]): void {
      const places = this.places();
      if (!places) return;
      let unread = false;
      for (const entry of entries) {
         const build = namedBuildOf(entry);
         const settings = this.settingsNow(entry.destination);
         if (build && settings)
            unread = places.bound(build, settings) || unread;
      }
      if (!unread) return;
      // It outlives the bind: never under a query's pin.
      void outsideQueryPin(() => this.statuses()).catch((error: unknown) =>
         logger.warn("Could not read the commits of the extracts just bound", {
            environmentName: this.env.environmentName,
            packageName: this.pkg.packageName,
            code: errorCodeOf(error),
         }),
      );
   }

   /** Whether `entry`'s build is known to be at another place than its destination has now. */
   isElsewhere(entry: ExtractManifestEntry): boolean {
      const build = namedBuildOf(entry);
      const destination = this.settingsNow(entry.destination);
      if (!build || !destination) return false;
      return this.places()?.elsewhere(build, destination) ?? false;
   }

   private settingsNow(name: string | undefined): ApiConnection | undefined {
      return name === undefined
         ? undefined
         : settingsIn(this.env, this.env.destinationConfig(), name);
   }

   private upstreamRefusals: () => UpstreamRefusals = () => () => undefined;

   /**
    * `read` is asked once for each list of extracts, at a statement and by
    * `/status`: before a first plan lands it plans the whole package by text.
    */
   setUpstreamRefusals(read: () => UpstreamRefusals): void {
      this.upstreamRefusals = read;
   }

   private copyChecks: (declared: string) => CopyCheck | undefined = () =>
      undefined;

   /** How the copies of the extract declared as `<connection>.<name>` are judged once one is bound. */
   setCopyChecks(read: (declared: string) => CopyCheck | undefined): void {
      this.copyChecks = read;
   }

   /** Why no other extract is built from the copy `read` of the one declared as `<connection>.<name>`. */
   async refusalToBuildFrom(
      declared: string,
      read: CopyRead,
   ): Promise<SourceRefusedError | undefined> {
      const bound = await this.boundToRead(declared.split(".")[0]);
      return bound instanceof ExtractBoundConnection
         ? bound.refusalToBuildFrom(declared, read)
         : undefined;
   }

   /**
    * Why the copy that now answers for the extract declared as
    * `<connection>.<name>` may not: its columns differ. Undefined where none
    * answers or it cannot be read, which only a query that uses it is told.
    */
   async servedCopyRefusal(
      declared: string,
   ): Promise<SourceRefusedError | undefined> {
      // `declared` is in lower case, and a connection's name is not.
      const { declarations } = await this.toRead(
         declared.split(".")[0],
         this.current(),
      );
      const d = declarations.find(
         (each) =>
            `${each.connection}.${each.target}`.toLowerCase() === declared,
      );
      const bound = d && (await this.boundToRead(d.connection));
      return bound instanceof ExtractBoundConnection
         ? bound.servedCopyRefusal(declared)
         : undefined;
   }

   /** The bound connection `name` of an extract, for a query or a build. */
   private boundToRead(name: string): Promise<Connection | undefined> {
      return this.toRead(name, this.lookup(name));
   }

   /** `opened`, whose failure is the managed database `name`'s, as a query or a build is told. */
   private toRead<T>(name: string, opened: Promise<T>): Promise<T> {
      return opened.catch((error: unknown) => {
         const answered = asUnreadableCatalog(error, name);
         if (answered !== error) {
            logger.warn("An extract's managed database could not be opened", {
               connectionName: name,
               code: errorCodeOf(error),
               error:
                  withheldFatalMessage(error) ??
                  redactSecrets(errMessage(error)),
            });
         }
         throw answered;
      });
   }

   /** Bind `config`'s lookups through this binder. */
   register(config: MalloyConfig): this {
      registerExtractRerooter(config, this);
      return this;
   }

   /** Whether the served models declare an extract into connection `name`. */
   async bindsConnection(name: string): Promise<boolean> {
      const { declarations } = await this.current();
      return declarations.some((d) => d.connection === name);
   }

   /**
    * The package's declarations, read now from disk and `overlay`. Throws
    * {@link ExtractDeclarationError} when any cannot be bound.
    */
   async scan(
      overlay?: ReadonlyMap<string, string>,
      whatIf = false,
      refreshOrigins = false,
   ): Promise<ExtractScan> {
      if (whatIf && !checkOpens.getStore()) {
         return checkOpens.run(new Map(), () =>
            this.scan(overlay, whatIf, refreshOrigins),
         );
      }
      if (!schemaWaits.getStore()) {
         const waits = newSchemaWaits();
         const scan = await schemaWaits.run(waits, () =>
            this.scan(overlay, whatIf, refreshOrigins),
         );
         this.waitsOf.set(scan, waits);
         return scan;
      }
      if (!translationScope.getStore()?.open) {
         return inOneOperation(() =>
            this.scan(overlay, whatIf, refreshOrigins),
         );
      }
      if (this.env.entriesAtLoad) {
         this.entriesAtLoad = await this.env.entriesAtLoad.catch(() => []);
      }
      const scan = await scanExtracts({
         packagePath: this.pkg.packagePath,
         ...(overlay && overlay.size > 0 ? { overlay } : {}),
         storage: this.storageRewriteContext(),
      });
      if (refreshOrigins) this.originsReadAt.set(scan, Date.now());
      const findings = [...scan.findings];
      // Where each connection's extracts would be built: a declaration that
      // no destination can build fails the load, as one that is miswritten does.
      const placed = new Map<
         string,
         Awaited<ReturnType<typeof this.placement>>
      >();
      for (const d of scan.declarations) {
         if (!placed.has(d.connection)) {
            placed.set(d.connection, await this.placement(d.connection));
         }
         const placement = placed.get(d.connection)!;
         if (!("problem" in placement)) continue;
         const declared = `${d.connection}.${d.target}`;
         findings.push(
            placement.problem === "extract-into-invalid"
               ? {
                    code: placement.problem,
                    modelPath: d.modelPath,
                    line: d.at.line,
                    message: `#(extract) on ${d.queryName}: ${INTO_INVALID}`,
                    into: intoOf(d),
                 }
               : {
                    code: "extract-destination-unconfigured",
                    modelPath: d.modelPath,
                    line: d.at.line,
                    message: placement.unknown
                       ? destinationUnknown(declared, d.connection)
                       : destinationUnconfigured(declared, d.connection),
                    connection: d.connection,
                    into: intoOf(d),
                 },
         );
      }
      // A connection no configuration names leaves its dataset identity
      // unknown, so no address can be computed: the load fails, as for a
      // destination. One that is configured but down is the origin's state.
      const configured = new Map<string, boolean>();
      for (const d of scan.declarations) {
         for (const c of d.readsConnections) {
            if (!configured.has(c)) {
               configured.set(
                  c,
                  !("unknown" in (await this.connectionConfig(c))),
               );
            }
            if (configured.get(c)) continue;
            findings.push({
               code: "extract-origin-unconfigured",
               modelPath: d.modelPath,
               line: d.at.line,
               message: originUnconfigured(d.queryName, c),
               into: intoOf(d),
            });
         }
      }
      if (findings.length > 0) {
         throw new ExtractDeclarationError(findings);
      }
      if (this.env.placesOnly) return scan;
      const describes: Describes = {
         whatIf,
         memo: new Map(),
         opened: new Map(),
      };
      // A compile check describes the extracts its text adds or changes
      // first, as many at once as a load does.
      if (whatIf) {
         const into = new Set(scan.declarations.map((d) => d.connection));
         await this.describeEach(scan.declarations, scan, into, describes);
      }
      // A version accepted before serves by its last check's findings.
      if (!whatIf && !this.describesOnLoad) {
         await this.translateSharedDefinitions(scan);
         await this.assertLoadOutcomes(scan);
         return this.checkedAgainstLive(scan, () => true, !overlay?.size);
      }
      const found = await this.describeHandWritten(scan, describes);
      const derived =
         found.size === 0
            ? scan
            : {
                 ...scan,
                 declarations: scan.declarations.map((d) =>
                    found.has(d) ? { ...d, ...found.get(d) } : d,
                 ),
              };
      // An extract whose definitions the describe pass could not translate (its
      // origin is down) is left out: they would only fail again, one set at a
      // time. One with a finding whose definitions did translate stays, so its
      // prediction extends them rather than translating them on its own.
      const translated = this.translationsOf(scan).ownText;
      const answered = (d: ExtractDeclaration) => {
         const parts = d.originFinding && ownTextParts(d);
         return !parts || translated.has(parts.definitions);
      };
      await this.translateSharedDefinitions(
         derived,
         derived.declarations.filter(answered),
      );
      await this.assertLoadOutcomes(derived);
      if (!whatIf) this.loadDescribes = describes.memo;
      return this.checkedAgainstLive(
         derived,
         answered,
         !whatIf && !overlay?.size,
      );
   }

   /**
    * `scan` with each extract whose text does not match what a live query
    * reads refused alone ({@link liveMismatch}), and each that copies a
    * refused one's copy, at any depth. One whose origin did not answer
    * (`answered`) is compared when it is planned.
    */
   private async checkedAgainstLive(
      scan: ExtractScan,
      answered: (d: ExtractDeclaration) => boolean,
      /** The texts of the version, and no edit of them. */
      isAsPublished: boolean,
   ): Promise<ExtractScan> {
      if (this.env.comparedLater) return scan;
      const refused = await this.refusedIn(scan, answered, isAsPublished);
      if (refused.size === 0) return scan;
      // A new scan: `scan`'s connections were bound without the refusals.
      const alone = new Map(
         [...refused].map(([d, refusedAlone]) => [d, { ...d, refusedAlone }]),
      );
      return {
         ...scan,
         declarations: scan.declarations.map((d) => alone.get(d) ?? d),
         ...(scan.modelRefinements
            ? {
                 modelRefinements: scan.modelRefinements.map((r) => ({
                    ...r,
                    declaration: alone.get(r.declaration) ?? r.declaration,
                 })),
              }
            : {}),
      };
   }

   /** Each of `scan` that is refused alone, and each that copies one. */
   private async refusedIn(
      scan: ExtractScan,
      answered: (d: ExtractDeclaration) => boolean,
      isAsPublished: boolean,
   ): Promise<RefusedAlone> {
      const refused: RefusedAlone = new Map();
      const yielder = createEventLoopYielder();
      for (const d of scan.declarations) {
         const before = isAsPublished
            ? this.env.compared?.get(comparedId(d))
            : undefined;
         if (before) {
            if (before.mismatch) refused.set(d, before.mismatch);
            else this.matchesLive.add(d);
            continue;
         }
         if (!answered(d)) continue;
         await yielder.maybeYield();
         const mismatch = await this.liveMismatch(d, scan);
         if (mismatch) refused.set(d, mismatch);
      }
      refuseCopies(scan.declarations, refused);
      return refused;
   }

   /**
    * Why `d`, which has no columns, is refused alone: found now, for the job compares
    * only after the files that read it have compiled.
    */
   private async refusedNow(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<ExtractRefusal | undefined> {
      if (!this.env.comparedLater) return undefined;
      let found = this.comparedNow.get(scan);
      if (!found) {
         // A compile of `scan` waits for this. So that this waits for none of them,
         // it goes over the same extracts bound apart, with predictions of their own.
         const apart = { ...scan };
         this.boundApart.add(apart);
         const compare = () =>
            inOneOperation(() => this.refusedIn(apart, () => true, false));
         const { capture } = this.env;
         found = predictingNow.exit(() =>
            capture ? capture.ofNoTarget(compare) : compare(),
         );
         this.comparedNow.set(scan, found);
      }
      return (await found).get(d);
   }

   /**
    * By the scan, every extract of it compared, once one has no columns. All of them
    * before the first stand-in column is given: a comparison over one tells nothing.
    */
   private readonly comparedNow = new WeakMap<
      ExtractScan,
      Promise<RefusedAlone>
   >();

   /** The scans of {@link refusedNow}: their connections share nothing with another's, and never ask it. */
   private readonly boundApart = new WeakSet<ExtractScan>();

   /** The declarations {@link liveMismatch} found to match. */
   private readonly matchesLive = new WeakSet<ExtractDeclaration>();
   /** Those a plan found not to, so a later one need not find it again. */
   private readonly differsFromLive = new WeakMap<
      ExtractDeclaration,
      ExtractRefusal
   >();

   /** The extracts that ran into a wait's limit in a plan ({@link ExtractPlanWaits}), by their own reads and in a comparison. */
   private readonly lateReads = new LateExtracts((name) =>
      this.env.connections?.().find((c) => c.name === name),
   );
   private readonly lateComparisons = new LateExtracts();

   /** Whether an origin kept the last plan from deciding an extract. */
   private metOutage = false;
   private meetsOutage = false;
   get planUndecided(): boolean {
      return this.metOutage;
   }

   /** Each extract found to differ from its live query, here or by a copy before, by its text ({@link textKey}): for the next load's {@link ExtractEnvironment.differed}. */
   extractsThatDiffer(): Map<string, ExtractRefusal> {
      if (!this.adopted) return new Map(this.env.differed);
      return new Map(
         this.adopted.declarations.flatMap((d) => {
            const before = this.matchesLive.has(d)
               ? undefined
               : this.env.differed?.get(textKey(d));
            const refusal =
               this.differsFromLive.get(d) ?? d.refusedAlone ?? before;
            return refusal ? [[textKey(d), refusal] as const] : [];
         }),
      );
   }

   /**
    * The tables that the extract into `target`, and each whose copy it reads, ask for, as
    * their text names them. Undefined before a scan.
    */
   tablesAskedFor(
      target: string,
   ): { connection: string; path: string }[] | undefined {
      if (!this.adopted) return undefined;
      const byTarget = new Map(
         this.adopted.declarations.map((d) => [
            `${d.connection}.${d.target}`.toLowerCase(),
            d,
         ]),
      );
      const under = new Set([target.toLowerCase()]);
      // The loop goes on into what it adds.
      for (const each of under) {
         for (const copied of byTarget.get(each)?.copies ?? []) {
            under.add(copied);
         }
      }
      return [...under].flatMap((each) =>
         (byTarget.get(each)?.tableReads ?? []).flatMap(
            ({ connection, path }) =>
               path === undefined ? [] : [{ connection, path }],
         ),
      );
   }

   /**
    * Every extract as its text alone tells it, asking no database: what its
    * readers go by until a first plan lands. Undefined before a scan.
    */
   planByText(): PlannedExtract[] | undefined {
      const scan = this.adopted;
      if (!scan) return undefined;
      const waits: RefusedAlone = new Map();
      for (const d of scan.declarations) {
         const decided =
            this.differsFromLive.get(d) ?? this.env.differed?.get(textKey(d));
         if (decided && !this.matchesLive.has(d)) waits.set(d, decided);
         else if (waitsForLive(d) && !this.matchesLive.has(d)) {
            waits.set(d, {
               code: "extract-origin-unreachable",
               message: `${d.queryName} is not planned yet`,
               undecided: "read",
            });
         }
      }
      refuseCopies(scan.declarations, waits);
      return scan.declarations.map((d) => ({
         sourceEntityId: "",
         sourceID: mkSourceID(d.queryName, d.modelPath),
         target: `${d.connection}.${d.target}`,
         connection: d.connection,
         table: d.target,
         address: "",
         queryName: d.queryName,
         targetKind: d.targetKind,
         modelPath: d.modelPath,
         line: d.at.line,
         originConnection: d.connection,
         originDialect: "",
         sql: "",
         columns: [],
         upstreams: [],
         upstreamAddresses: {},
         exactCompare: [],
         reads: readsOf(d),
         ...(queryExpressionOf(d)
            ? { queryExpression: queryExpressionOf(d) }
            : {}),
         ...(passesAnArgument(d) ? { argumentsUnread: "origin" as const } : {}),
         ...(d.copies?.length ? { copiesUnread: [...d.copies] } : {}),
         ...(waits.has(d) ? { refusal: waits.get(d)! } : {}),
      }));
   }

   /**
    * Why `d`'s text does not match what a live query reads, the two compared
    * as compiled (extract_live_check.ts), or undefined. One a load could not
    * compare is left to its plan (which gives its `waits`), and that leaves it
    * undecided: not built, nor read when {@link waitsForLive}.
    */
   private async liveMismatch(
      d: ExtractDeclaration,
      scan: ExtractScan,
      waits?: ExtractPlanWaits,
   ): Promise<ExtractRefusal | undefined> {
      if (d.callerDependent) return undefined;
      const building = waits !== undefined;
      const twice = d.namedTwice;
      const invalid = (what: string) => storedCopyInvalid(d, what);
      const expression = queryExpressionOf(d);
      if (expression === undefined) {
         return invalid("its query cannot be read apart from its name");
      }
      const shared = this.translationsOf(scan);
      let live = (shared.live ??= this.writtenFiles(
         scan,
         this.liveConnections(scan),
      ));
      // Those it copies, itself or through another.
      const copied = new Set(withCopied(d, scan));
      copied.delete(d);
      // The live query compiles in its whole file.
      const inItsFile = scan.declarations.filter(
         (o) => o.modelPath === d.modelPath,
      );
      // In a load or a check, longer than one read's own limit: a read that is
      // given up is then known to be, and its connection not waited for again.
      const newDeadline = () =>
         waits?.comparison(d, inItsFile) ??
         new DescribeDeadline(DEFAULT_DESCRIBE_TIMEOUT_MS + ALL_SILENT_MS);
      try {
         let deadline = newDeadline();
         const buildOf = async (
            text: Pick<ExtractDeclaration, "compileText" | "compileQuery">,
         ) => {
            const source = await deadline.bound(
               d.queryName,
               this.buildSourceOf(
                  {
                     compileText: sqlAsWritten(text.compileText),
                     ...(text.compileQuery !== undefined
                        ? { compileQuery: sqlAsWritten(text.compileQuery) }
                        : {}),
                     compileQueryName: d.compileQueryName,
                  },
                  scan,
               ),
            );
            const sql = await deadline.bound(
               d.queryName,
               buildSQL(declaredBuild(source)),
            );
            return { sql, connectionName: source.connectionName };
         };
         const compiles = async (written: WrittenFiles) => {
            if (written.fails.has(d.modelPath)) return false;
            try {
               await newDeadline().bound(
                  d.queryName,
                  this.writtenModel(written, d).getModel(),
               );
               return true;
            } catch {
               written.fails.add(d.modelPath);
               return false;
            }
         };
         const overCopies = (asWritten?: ReadonlySet<ExtractDeclaration>) => {
            deadline = newDeadline();
            return this.filesOverCopies(scan, deadline, d.queryName, asWritten);
         };
         // The extract's own text first: one it cannot compile is never
         // built, and a cycle of copies is refused there, where a compile of
         // the whole file would wait on itself. Wrapped as its build wraps it:
         // Malloy can give a parameter another default there than in a query.
         let stored = await buildOf({ ...d, ...d.unchained });
         // The rest of its file may compile only over copies: a join of a
         // target to a table of its destination, or to one of another origin,
         // or an extract whose origin does not answer. That says nothing of
         // this one's query, so the file is then compiled as it is served,
         // but for the extracts this one copies. Left to its plan at a load.
         if (!(await compiles(live))) {
            if (!building) return undefined;
            live = await overCopies(copied);
            // Such a join may be on an extract that it copies: then what is
            // built, which reads that one's copy, is compared with the query
            // over that copy. That one is compared with its own live query,
            // and refused with those that copy it ({@link refuseCopies}).
            if (copied.size > 0 && !(await compiles(live))) {
               live = await overCopies();
               stored = await buildOf(d);
            }
         }
         // Loading a query starts its compile, so only now.
         // malloy-text: the author's own query expression, re-emitted token for token
         const liveQuery = this.writtenModel(live, d).loadQuery(
            sqlAsWritten(`run: ${expression}`),
         );
         const [asked, taken] = await deadline.bound(
            d.queryName,
            Promise.all([
               readPreparedQuery(liveQuery),
               liveQuery.getPreparedQuery(),
            ]),
         );
         const perCaller = perCallerRead(asked, taken.givens.keys());
         const ofCaller = perCallerMismatch(d, perCaller);
         if (ofCaller) return ofCaller;
         const asks = await deadline.bound(
            d.queryName,
            buildPrepared(declaredBuild(liveQuery)),
         );
         const mismatch = mismatchIn(d, {
            stored: { sql: stored.sql, connection: stored.connectionName },
            live: { sql: asks.sql, connection: asks.connectionName },
            perCaller,
         });
         if (mismatch) return mismatch;
      } catch (error) {
         // A compile over a stand-in column shows nothing of the two.
         const again =
            unansweredByOrigin(error) ||
            [...(await this.boundConnections(scan)).values()].some(
               (c) => c.standIns.size > 0,
            );
         if (twice && !again) {
            return invalid("one of the two does not compile");
         }

         // Told before, for the same text: an outage does not take it back.
         const before = this.env.differed?.get(textKey(d));
         if (before) return before;
         if (building && again) this.meetsOutage = true;
         if (notReached(error)) {
            noteUnchecked(d, failureTextOf(error));
         }
         return building
            ? {
                 code: notReached(error)
                    ? "extract-origin-unreachable"
                    : "extract-origin-incompatible",
                 message: `${d.queryName} could not be compared with its live query (${unreadWhat(error)}), and is not built until it is${again ? ". It is tried again" : ""}`,
                 undecided: waitsForLive(d) ? "read" : "build",
              }
            : undefined;
      }
      this.matchesLive.add(d);
      return undefined;
   }

   /**
    * `scan`'s files with each extract read from its copy but those of
    * `asWritten`; without it every one, each as an extract that copies it
    * reads it. Made once per set in an operation ({@link translationScope}),
    * within `deadline`: a failure is not kept, so the next asks again.
    */
   private async filesOverCopies(
      scan: ExtractScan,
      deadline: DescribeDeadline,
      what: string,
      asWritten?: ReadonlySet<ExtractDeclaration>,
      /** Those whose copies carry what their outputs look like live. */
      carry: ReadonlySet<ExtractDeclaration> = new Set(
         asWritten ? scan.declarations : [],
      ),
   ): Promise<WrittenFiles> {
      const kept = (this.translationsOf(scan).overCopies ??= new Map());
      const among = (some: ReadonlySet<ExtractDeclaration>) =>
         scan.declarations.flatMap((o, at) => (some.has(o) ? [at] : [])).join();
      const key = `${among(asWritten ?? new Set())}|${among(carry)}`;
      let made = kept.get(key);
      if (!made) {
         const put = asWritten && rerootsBut(asWritten, scan);
         made = this.rerootedFiles(
            scan,
            put && ((e) => put.has(e)),
            carry,
         ).then((texts) =>
            this.writtenFiles(scan, this.liveConnections(scan), texts),
         );
         kept.set(key, made);
      }
      try {
         return await deadline.bound(what, made);
      } catch (error) {
         if (kept.get(key) === made) kept.delete(key);
         throw error;
      }
   }

   /**
    * Translates each set of definitions `declarations` (by default all of
    * `scan`'s) share, outside every prediction, each after a check of the
    * event loop's budget: before the targets' predictions run, so a target
    * those definitions read is predicted within its own set, where a cycle is
    * refused as before, and the predictions after it extend a finished
    * translation ({@link predictionModel}); and before the describes
    * ({@link describeEach}), so each of their compiles extends one.
    *
    * One set at a time unless `concurrency` says more: a set may read an
    * extract's target, and two predictions started from translations running
    * at once could each wait on the other. Sets that read no extract
    * connection start no prediction, so they may run together, and their
    * origin schema reads overlap.
    */
   private async translateSharedDefinitions(
      scan: ExtractScan,
      declarations: readonly ExtractDeclaration[] = scan.declarations,
      concurrency = 1,
   ): Promise<void> {
      const shared = new Set<string>();
      for (const d of declarations) {
         const parts = ownTextParts(d);
         if (parts) shared.add(parts.definitions);
      }
      const yielder = createEventLoopYielder();
      await runBounded(
         [...shared].map((definitions) => async () => {
            await yielder.maybeYield();
            await this.sharedDefinitions(definitions, scan)
               .getModel()
               .catch(() => undefined);
         }),
         concurrency,
      );
   }

   /**
    * Where each retired `storage=` declaration would extract into, for its
    * refusal's rewrite: the managed DuckLake connection over its
    * destination's catalog. When more than one
    * managed connection, or more than one destination, is over that catalog,
    * only a managed connection of the destination's name is chosen; with
    * none, the candidates are named and the load fails.
    */
   private storageRewriteContext(): StorageScanContext {
      const destinations = this.env.destinations();
      const managed = (this.env.connections?.() ?? [])
         .filter((c) => c.managed === true && c.type === "ducklake" && c.name)
         .map((c) => c as ApiConnection & { name: string });
      return {
         managedOver: (name) => {
            const destination = destinations.find((d) => d.name === name);
            if (!destination) return undefined;
            const over = onSameCatalog(destination, managed);
            const named = over.find((c) => c.name === name);
            if (named) return named.name;
            const namedDestinations = destinations.filter((d) => !!d.name);
            const shared = onSameCatalog(destination, namedDestinations);
            // The destination the plan builds the connection's extracts in
            // (destinationFor) must be this one: an implicit match can pair
            // it with another destination that names its schema alike.
            const builtIn =
               over.length === 1
                  ? destinationFor(over[0].name, over[0], namedDestinations)
                  : undefined;
            if (
               over.length === 1 &&
               shared.length === 1 &&
               builtIn?.name === name
            ) {
               return over[0].name;
            }
            if (over.length === 0) return undefined;
            return {
               candidates: over.map((c) => c.name).sort(),
               destinations: [
                  ...new Set([
                     ...shared.map((d) => d.name!),
                     ...(builtIn ? [builtIn.name] : []),
                  ]),
               ].sort(),
            };
         },
         // Each file compiled as written, over the package's own connections,
         // with a check of the event loop's budget before each.
         sourceRoots: async (files, read, written) => {
            const runtime = new Runtime({
               urlReader: {
                  readURL: async (url: URL) => {
                     const text = await read(url.toString());
                     if (text === undefined) {
                        throw new Error(`${url} is not a package file`);
                     }
                     return text;
                  },
               },
               connections: {
                  lookupConnection: async (name) => {
                     try {
                        return readsRecorded(
                           await this.answeredAsWritten(name, written),
                           name ?? "",
                           reads,
                        );
                     } catch (error) {
                        // A connection that cannot be opened now (its lookup
                        // failing, a DuckDB attach failing) is an outage,
                        // whatever its error says: unreachable.
                        if (!isUnknownConnection(error)) {
                           reads.unreachable.push(
                              `${name}: ${failureTextOf(error)}`,
                           );
                        }
                        throw error;
                     }
                  },
               },
               // The files cannot change within the call, so an import
               // translated for one declaring file serves every other.
               cacheManager: new CacheManager(new InMemoryModelCache()),
            });
            const out = new Map<
               string,
               | Map<string, SourceRoot>
               | { error: string }
               | { unreachable: string }
               | { incompatible: string; error: string }
            >();
            /** The origin reads the current file's compile could not make. */
            let reads: OriginReads = { unreachable: [], incompatible: [] };
            const yielder = createEventLoopYielder();
            for (const file of files) {
               await yielder.maybeYield();
               reads = { unreachable: [], incompatible: [] };
               try {
                  const model = await runtime
                     .loadModel(new URL(file.url))
                     .getModel();
                  const contents = modelDefOf(model).contents as Record<
                     string,
                     unknown
                  >;
                  out.set(
                     file.modelPath,
                     new Map(
                        file.sources.map(({ name, head }) => [
                           name,
                           sourceRootOf(
                              contents[name],
                              head === undefined ? undefined : contents[head],
                           ),
                        ]),
                     ),
                  );
               } catch (error) {
                  // Never decided from its text: an origin that could not be
                  // read is the origin's state; anything else is the file's.
                  out.set(
                     file.modelPath,
                     reads.unreachable.length > 0
                        ? {
                             unreachable: [...new Set(reads.unreachable)].join(
                                "; ",
                             ),
                          }
                        : reads.incompatible.length > 0
                          ? {
                               incompatible: [
                                  ...new Set(reads.incompatible),
                               ].join("; "),
                               error: compileErrorsOf(error),
                            }
                          : { error: failureTextOf(error) },
                  );
               }
            }
            return out;
         },
      };
   }

   /**
    * What each hand-written extract's describe at its origin found, for
    * those it found something of (docs/extracts.md, "Findings"): its first
    * finding, an author's ahead of the origin's state, is what the outcome
    * rule ({@link assertLoadOutcomes}) decides by, which fails the load,
    * holds a bound generation, or refuses it alone.
    */
   private async describeHandWritten(
      scan: ExtractScan,
      describes: Describes,
      declarations: readonly ExtractDeclaration[] = scan.declarations,
   ): Promise<
      Map<
         ExtractDeclaration,
         Required<Pick<ExtractDeclaration, "originFinding" | "originFindings">>
      >
   > {
      const into = new Set(scan.declarations.map((d) => d.connection));
      const described: Awaited<ReturnType<typeof this.describeHandWritten>> =
         new Map();
      const handWritten = declarations.filter((d) => !d.shapeUndecided);
      const results = await this.describeEach(
         handWritten,
         scan,
         into,
         describes,
      );
      for (const [i, d] of handWritten.entries()) {
         const found = results[i]?.findings;
         if (!found || found.length === 0) continue;
         const first =
            found.find(
               (f) => !ORIGIN_STATE_CODES.has(f.code as ExtractFindingCode),
            ) ?? found[0];
         const full = (f: (typeof found)[number]) =>
            markTurnedAwayAs(
               {
                  code: f.code,
                  message: f.message,
                  ...(f.why ? { why: f.why } : {}),
                  ...(f.detail !== undefined ? { detail: f.detail } : {}),
                  ...(f.fix.length > 0
                     ? { fix: [...f.fix] as ExtractRefusal["fix"] }
                     : {}),
               },
               f,
            );
         described.set(d, {
            originFinding: markTurnedAwayAs(
               {
                  code: first.code,
                  message: first.message,
                  ...(first.detail !== undefined
                     ? { detail: first.detail }
                     : {}),
               },
               first,
            ),
            originFindings: [first, ...found.filter((f) => f !== first)].map(
               full,
            ),
         });
      }
      return described;
   }

   /**
    * Fail the load for each extract, hand-written or generated, whose
    * finding at load the outcome rule (extract_origin_state.ts,
    * `loadOutcome`) does not let it outlive: the binding says what only it
    * can (an address it cannot have, what its prediction refuses, and
    * whether a generation is bound at the address it has, in the manifest
    * bound now or, on a load before one is, the manifest it will bind).
    */
   private async assertLoadOutcomes(scan: ExtractScan): Promise<void> {
      const findings: ExtractFinding[] = [];
      const entries = this.manifestEntries();
      for (const name of new Set(scan.declarations.map((d) => d.connection))) {
         const bound = await this.lookup(name, scan);
         if (!(bound instanceof ExtractBoundConnection)) continue;
         for (const {
            declaration,
            finding,
            generationBound,
         } of await bound.loadVerdicts(entries)) {
            if (!finding) continue;
            // One a check found after the publish never fails a load.
            if (this.checkFound(finding)) continue;
            if (loadOutcome(finding, generationBound) !== "fails_load") {
               continue;
            }
            findings.push({
               code: finding.code,
               modelPath: declaration.modelPath,
               line: declaration.at.line,
               message: finding.message,
               ...(finding.detail !== undefined
                  ? { detail: finding.detail }
                  : {}),
               into: intoOf(declaration),
            });
         }
      }
      if (findings.length > 0) throw new ExtractDeclarationError(findings);
   }

   /** Whether `finding` is one the last check found, not this load. */
   private checkFound(finding: ExtractRefusal): boolean {
      for (const findings of this.originFindings.values()) {
         if (findings.includes(finding)) return true;
      }
      return false;
   }

   /** A generated extract query's prepared query, compiled from its own text. Throws what the compile throws. */
   private async compileGenerated(d: ExtractDeclaration, scan: ExtractScan) {
      return this.ownTextModel(d, scan)
         .loadQueryByName(d.compileQueryName)
         .getPreparedQuery();
   }

   /**
    * Each of `declarations` described at its origin, at most
    * LOAD_DESCRIBE_CONCURRENCY at once, each timed from when it starts, so
    * one waiting its turn is never timed out by the wait.
    */
   private async describeEach(
      declarations: readonly ExtractDeclaration[],
      scan: ExtractScan,
      into: ReadonlySet<string>,
      describes: Describes,
   ): Promise<(GeneratedDescription | undefined)[]> {
      // Each describe compiles its query on this thread first, extending the
      // definitions it shares. Those are translated before any describe
      // starts, as many sets at once as describe at once, each after a check
      // of the budget: a set that names its source reads that table's schema
      // from the origin, and those reads overlap. A described extract reads
      // no extract connection (describeAtOrigin skips one that does), so
      // translating its definitions starts no prediction. Each describe then
      // checks the budget before its compile, and the compiles overlap, as the
      // schema reads in them should.
      await this.translateSharedDefinitions(
         scan,
         this.env.describe
            ? declarations.filter(
                 (d) => !d.readsConnections.some((c) => into.has(c)),
              )
            : [],
         LOAD_DESCRIBE_CONCURRENCY,
      );
      const yielder = createEventLoopYielder();
      return runBounded(
         declarations.map((declaration) => async () => {
            const described = await this.describeAtOrigin(
               declaration,
               scan,
               into,
               describes,
               yielder,
            );
            const silent = described?.findings.find(
               ({ code }) => code === "extract-origin-unreachable",
            );
            if (silent) noteUnchecked(declaration, silent.message);
            return described;
         }),
         LOAD_DESCRIBE_CONCURRENCY,
      );
   }

   /**
    * Connection `name`, opened within `deadline` (a describe's), once per
    * scan: a later describe in the scan reads how the first open went.
    */
   private openWithin(
      name: string,
      deadline: DescribeDeadline,
      describes: Describes,
   ): Promise<Connection> {
      let open = describes.opened.get(name);
      if (!open) {
         open = deadline.bound(name, this.base(name));
         open.catch(() => undefined);
         describes.opened.set(name, open);
      }
      return open;
   }

   /**
    * An extract's describe at its origin, hand-written or generated, or
    * undefined when it has none: a chained extract, read from a copy, which
    * compares exactly, or a binding with no describe.
    */
   private async describeAtOrigin(
      d: ExtractDeclaration,
      scan: ExtractScan,
      into: ReadonlySet<string>,
      describes: Describes,
      yielder?: EventLoopYielder,
   ): Promise<GeneratedDescription | undefined> {
      if (!this.env.describe || d.readsConnections.some((c) => into.has(c))) {
         return undefined;
      }
      // One deadline for the whole describe, opening its connections
      // included: a compile check's short one, or a load's.
      const deadline = new DescribeDeadline(
         describes.whatIf
            ? WHAT_IF_DESCRIBE_TIMEOUT_MS
            : DEFAULT_DESCRIBE_TIMEOUT_MS,
      );
      // A connection that cannot be opened now (its lookup failing or not
      // answering in time, a DuckDB attach failing) is an outage:
      // unreachable, whatever its error says.
      for (const c of d.readsConnections) {
         const opened = await this.openWithin(c, deadline, describes).then(
            () => undefined,
            (error: unknown) => error,
         );
         if (opened !== undefined && !isUnknownConnection(opened)) {
            return {
               columns: [],
               notices: [],
               findings: [
                  {
                     code: "extract-origin-unreachable",
                     message: `${c} could not describe ${d.queryName}: ${failureTextOf(opened)}`,
                     why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
                     detail: describeFailureDetail(c, undefined, opened),
                     location: {},
                     fix: [],
                  },
               ],
            };
         }
      }
      const describe = this.env.describe;
      // A query that cannot be described: an origin that cannot be reached
      // refuses it alone; one that answers without what it reads (a table
      // dropped or renamed there) is incompatible with it. With a generation
      // bound either keeps serving, warned. `sent`: the query as sent to its
      // origin, once it compiled.
      const failed = (
         error: unknown,
         sent?: { connection: string; sql: string },
      ): GeneratedDescription => ({
         columns: [],
         notices: [],
         findings: [
            {
               code:
                  error instanceof DescribeTimeoutError ||
                  unreachableError(error)
                     ? "extract-origin-unreachable"
                     : "extract-origin-incompatible",
               message: `${d.readsConnections.join(", ")} could not describe ${d.queryName}: ${failureTextOf(error)}`,
               why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
               detail: describeFailureDetail(
                  sent?.connection ?? d.readsConnections.join(", "),
                  sent?.sql,
                  error,
               ),
               location: {},
               fix: [],
            },
         ],
      });
      let query: PreparedQuery;
      let facts: ReturnType<typeof compileFactsNow>;
      try {
         await yielder?.maybeYield();
         query = await this.compileGenerated(d, scan);
         facts = compileFactsNow(query);
      } catch (error) {
         return failed(error);
      }
      const connection = facts.connectionName;
      // An inspection: the origin describes the query's columns (their types
      // and collations), never a row of it.
      return readMetadata([facts.probe()], async ([sql]) => {
         try {
            const asked = { sql, columns: extractColumnShapes(query) };
            const options = {
               file: d.modelPath,
               target:
                  d.targetKind === "query"
                     ? { queryName: d.queryName }
                     : d.viewName !== undefined
                       ? { sourceName: d.sourceName!, viewName: d.viewName }
                       : { sourceName: d.sourceName! },
               exactCompare: d.exactCompare,
            };
            const key = describeKey(connection, asked, options);
            const known =
               describes.memo.get(key) ??
               (describes.whatIf ? this.loadDescribes.get(key) : undefined);
            if (known) return await known;
            const pending = (async () => {
               const base = await this.openWithin(
                  connection,
                  deadline,
                  describes,
               );
               return describe(base, asked, {
                  ...options,
                  timeoutMs: deadline.left(connection),
               });
            })();
            describes.memo.set(key, pending);
            return await pending;
         } catch (error) {
            return failed(error, { connection, sql });
         }
      });
   }

   /**
    * Connection `name`'s configuration, as its dataset identity is read
    * from: the environment's own configuration of it, never the connection
    * opened, so an origin that is down keeps its identity. A connection the
    * environment does not list (the package's sandbox) is looked up for the
    * configuration it records; when that lookup fails for anything but an
    * unknown name, the configuration is unknown (`outage`), and its identity
    * is an unrecorded connection's, which is the sandbox's either way.
    */
   private async connectionConfig(
      name: string,
   ): Promise<{ config?: ApiConnection; outage?: string } | { unknown: true }> {
      const configured = this.env.connections?.().find((c) => c.name === name);
      if (configured) return { config: configured };
      try {
         return {
            config: connectionConfigOf(await this.base(name)) as
               | ApiConnection
               | undefined,
         };
      } catch (error) {
         if (isUnknownConnection(error)) return { unknown: true };
         return { outage: failureTextOf(error) };
      }
   }

   /**
    * Where managed connection `name`'s extracts are built: its connection
    * and the storage destination over its catalog, or which finding refuses
    * it: `extract-into-invalid` when `name` is a connection that is not a
    * managed database, `extract-destination-unconfigured` when the
    * environment has no connection `name` (`unknown`), or when no
    * destination over its catalog builds outside what `name` itself reads.
    */
   private async placement(name: string): Promise<
      | { managed: Connection; destination: ExtractDestination }
      | {
           managed?: Connection;
           problem: "extract-into-invalid" | "extract-destination-unconfigured";
           /** The environment has no connection of the name. */
           unknown?: true;
        }
   > {
      // Only a name the environment does not have is miswritten: a lookup
      // that failed (a catalog being replaced, a transient database error)
      // fails the load as itself, retryable as it is.
      const managed = await this.base(name).catch((error: unknown) => {
         if (isUnknownConnection(error)) return undefined;
         throw error;
      });
      if (!managed) {
         return { problem: "extract-destination-unconfigured", unknown: true };
      }
      if (!isManagedConnection(managed)) {
         return { managed, problem: "extract-into-invalid" };
      }
      const destination = usableDestination(
         name,
         connectionConfigOf(managed) as ApiConnection | undefined,
         this.env.destinations(),
      );
      return destination
         ? { managed, destination }
         : { managed, problem: "extract-destination-unconfigured" };
   }

   /**
    * Serve `scan`'s bindings: the package's models were just installed from
    * a compile under it, so its queries now look their connections up
    * through it.
    */
   adopt(scan: ExtractScan): void {
      this.adopted = scan;
   }

   /**
    * The files the served scan read, each with its text's digest: a compile
    * elsewhere refuses any other text holding an extract note
    * ({@link boundExtractFiles}).
    */
   async boundFiles(): Promise<{ modelPath: string; sha256: string }[]> {
      const scan = await this.current();
      let files = this.boundFilesOf.get(scan);
      if (!files) {
         files = boundExtractFiles(scan);
         this.boundFilesOf.set(scan, files);
      }
      return files;
   }

   /**
    * This binder as a compile that serves its own copies of the package's
    * files asks it (a served copy): text holding an extract note in a file
    * the scan never read is refused ({@link ExtractUnboundError}), and every
    * other text is read as it is.
    */
   unboundGuard(): ExtractRerooter {
      return {
         rerootedText: async (modelPath, text) => {
            if (!declaresExtract(text)) return text;
            const scan = await this.current().catch(() => undefined);
            if (scan?.texts?.has(modelPath) || hasSyntaxError(text)) {
               return text;
            }
            throw new ExtractUnboundError(modelPath);
         },
         boundFiles: () => this.boundFiles(),
      };
   }

   /** Each scan's {@link boundFiles}, hashed once per scan. */
   private readonly boundFilesOf = new WeakMap<
      ExtractScan,
      { modelPath: string; sha256: string }[]
   >();

   /** The adopted scan, read from disk once when no compile has adopted one. */
   private async current(): Promise<ExtractScan> {
      if (this.adopted) return this.adopted;
      this.first ??= this.scan().then((scan) => {
         if (!this.adopted) this.adopt(scan);
         return this.adopted ?? scan;
      });
      // A failed read is not kept: the next lookup reads again.
      this.first.catch(() => {
         this.first = undefined;
      });
      return this.first;
   }

   /** The targets `connection` binds in the served models' scan, lower case. */
   async targetsOf(connection: string): Promise<ReadonlySet<string> | "every"> {
      // A scan an environment cannot place still names its targets, which
      // are denied all the same; one that cannot be read at all denies
      // every table of `main`: a denial never fails open.
      const scan = await this.current().catch(async () => {
         try {
            return await scanExtracts({
               packagePath: this.pkg.packagePath,
               storage: this.storageRewriteContext(),
            });
         } catch {
            return undefined;
         }
      });
      if (!scan) return "every";
      return new Set(
         scan.declarations
            .filter((d) => d.connection === connection)
            .map((d) => d.target.toLowerCase()),
      );
   }

   /**
    * `name`'s bound connection under `scan` (the served one when absent), or
    * undefined when `scan` declares no extract into it.
    */
   async lookup(
      name: string,
      scan?: ExtractScan,
   ): Promise<Connection | undefined> {
      const scoped = whatIf.getStore();
      const s =
         scan ??
         (scoped?.binder === this ? scoped.scan : undefined) ??
         (await this.current());
      const declared = s.declarations.filter((d) => d.connection === name);
      if (declared.length === 0) return undefined;
      const placement = await this.placement(name);
      // A scan refuses a declaration with no placement, so one is missing
      // here only when the environment changed since: its readers fail.
      const managed = placement.managed ?? (await this.base(name));
      const destination =
         "destination" in placement ? placement.destination : undefined;
      const destinationKey = `${destination?.name ?? ""}\u0000${destination?.schema ?? ""}`;
      const memo = this.resolved.get(s)?.get(name);
      if (memo?.managed === managed && memo.destination === destinationKey) {
         return memo.bound;
      }
      const remember = (bound: Connection): Connection => {
         let byName = this.resolved.get(s);
         if (!byName) {
            byName = new Map();
            this.resolved.set(s, byName);
         }
         byName.set(name, { managed, destination: destinationKey, bound });
         return bound;
      };
      const unreachable = !("problem" in placement)
         ? undefined
         : placement.problem === "extract-into-invalid"
           ? `extract-into-invalid: ${INTO_INVALID}`
           : `extract-destination-unconfigured: ${
                placement.unknown
                   ? destinationUnknown(`${name}.…`, name)
                   : destinationUnconfigured(`${name}.…`, name)
             }`;
      const targets = new Map<string, BoundTarget>();
      /** What `d` alone gives its address, and what refuses it. */
      const ownOf = async (d: ExtractDeclaration) => {
         const identities: Record<string, string> = {};
         const refusals: ExtractRefusal[] = d.refusedAlone
            ? [d.refusedAlone]
            : [];
         /** The package files its query reads, each by path and content. */
         const files: string[] = [];
         /** The patterns that named them. */
         const filePatterns: string[] = [];
         /** Each URL it reads as written, by its normalized form where that differs. */
         const urls = new Map<string, string>();
         const configs = new Map<
            string,
            { config?: ApiConnection } | undefined
         >();
         /** A connection the environment does not configure: refused alone. */
         let unconfigured: ExtractRefusal | undefined;
         /** A connection whose lookup failed (an outage): the origin's state. */
         let outage: ExtractRefusal | undefined;
         for (const c of d.readsConnections) {
            const looked = await this.connectionConfig(c);
            if ("unknown" in looked) {
               // The load refuses it (extract-origin-unconfigured); here only
               // when the environment changed since.
               unconfigured ??= {
                  code: "extract-origin-unreachable",
                  message: originUnconfigured(d.queryName, c),
               };
               configs.set(c, undefined);
               continue;
            }
            if (looked.outage !== undefined) {
               outage ??= {
                  code: "extract-origin-unreachable",
                  message: `${c} could not describe ${d.queryName}: ${looked.outage}`,
                  why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
               };
            }
            configs.set(c, { config: looked.config });
         }
         const readsFrom: ReadsFrom = Object.fromEntries(
            [...configs].map(([c, looked]) => [
               c,
               looked ? identityOrNull(c, looked.config) : null,
            ]),
         );
         // An origin it cannot read from at all refuses it first, and alone:
         // one code, never an identity's beside it.
         for (const [c, config] of configs) {
            const found = config
               ? connectionIdentityOf(c, config.config)
               : undefined;
            if (found && "unsupported" in found) {
               refusals.push({
                  code: "extract-origin-unsupported",
                  message: `${c} is a MotherDuck connection, which an extract cannot read from`,
                  why: found.unsupported,
               });
               break;
            }
         }
         // A DuckLake catalog is an origin only as a chain: another extract's
         // target, read through the connection the package extracts into.
         if (refusals.length === 0) {
            const extractedInto = new Set(
               s.declarations.map((x) => x.connection),
            );
            const outside = [...configs].find(
               ([c, config]) =>
                  config?.config?.type === "ducklake" && !extractedInto.has(c),
            );
            const read = d.unchainedRead
               ? `${d.unchainedRead.shown}, a managed destination catalog`
               : outside
                 ? `${outside[0]}, a DuckLake catalog`
                 : undefined;
            if (read !== undefined) {
               refusals.push({
                  code: "extract-origin-unsupported",
                  message: `${d.queryName} reads ${read}, outside a chain: an extract reads a DuckLake catalog only as a chain, through <connection>.table() of another extract's target in its package`,
                  why: DUCKLAKE_UNCHAINED,
               });
            }
         }
         // Built for no caller: a query that reads a given or a gated
         // source is refused before its identity is asked.
         if (
            refusals.length === 0 &&
            d.callerDependent &&
            !extractKeepsGate("copied_query")
         ) {
            refusals.push({
               code: EXTRACT_GATE_REFUSAL,
               message: d.callerDependent,
            });
         }
         for (const c of refusals.length > 0 ? [] : d.readsConnections) {
            // Its data identity, never a credential: a rotated password or
            // key keeps the extract's table (extract_connection_identity.ts).
            // One that does not resolve, or has none, is never hashed: the
            // address would move when it did.
            // One the environment does not configure is refused below.
            const config = configs.get(c);
            if (!config) continue;
            const found = connectionIdentityOf(c, config.config);
            if ("unsupported" in found) {
               continue;
            } else if ("missing" in found) {
               const fields = found.missing.join(", ");
               refusals.push({
                  code: "extract-connection-identity-incomplete",
                  message: `${d.queryName} reads ${c}, whose configuration does not say which dataset it reaches (${fields}): an extract's table name hashes that, so set ${fields} on ${c}`,
               });
            } else if ("unread" in found) {
               refusals.push({
                  code: "extract-connection-identity-incomplete",
                  message: `${d.queryName} reads ${c}, ${found.unread}`,
               });
            } else {
               identities[c] = found.identity;
            }
            for (const read of d.tableReads ?? []) {
               if (read.connection !== c) continue;
               const verdict = unqualifiedRead(
                  d.queryName,
                  c,
                  read.path,
                  config?.config?.type,
                  nodePath.resolve(this.pkg.packagePath),
               );
               if (verdict && "url" in verdict) {
                  const named = urlIdentity(verdict.url);
                  if ("refused" in named) {
                     refusals.push(
                        urlRefusal(named.refused, d.queryName, verdict.url, c),
                     );
                  } else if (named.identity !== verdict.url) {
                     urls.set(verdict.url, named.identity);
                  }
               } else if (verdict && "file" in verdict) {
                  const named = await this.packageFiles(verdict.file);
                  if ("missing" in named) {
                     refusals.push({
                        code: "extract-origin-unreachable",
                        message: `${c} could not describe ${d.queryName}: ${read.path} matches no file`,
                        why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
                     });
                  } else if ("identity" in named) {
                     files.push(named.identity);
                     filePatterns.push(verdict.file);
                  } else {
                     refusals.push({
                        code: "extract-file-outside-package",
                        message: `${d.queryName} reads the file ${read.path} on ${c}, outside the package (${named.refused}): an extract reads a file by a path inside the package or by a URL`,
                     });
                  }
               } else if (verdict) {
                  refusals.push(verdict);
               }
            }
         }
         // A connection the environment does not configure leaves its dataset
         // identity unknown, so no address can be computed: refused alone,
         // whatever is bound. An identity comes from the connection's
         // configuration, never from opening it, so an origin that is down
         // (its lookup failing, a DuckDB attach failing) still has its
         // address, and is decided below by what is bound there.
         // Hashed with each URL in its normalized form: a credential in a
         // URL's userinfo never reaches the address.
         const hashed = withUrlsNormalized(d, urls);
         if (refusals.length === 0 && unconfigured) {
            refusals.push(unconfigured);
         }
         // An extract's describe at load found something of its origin
         // (its state, or that it cannot be reached), or a hand-written
         // source's shape could not be read: the outcome rule decides it.
         const originFinding = d.originFinding ?? d.shapeUndecided ?? outage;
         return {
            refusals,
            identities,
            files,
            filePatterns,
            hashed,
            readsFrom,
            originFinding,
         };
      };
      // An extract's address takes in that of each extract whose copy it
      // reads, so it moves when anything under it does. The scan names those
      // (`copies`), so no query is compiled for an address.
      const named = new Map(
         s.declarations.map((x) => [
            `${x.connection}.${x.target}`.toLowerCase(),
            x,
         ]),
      );
      /** The extracts whose copies `d` reads, each once, by its name there. */
      const copiedBy = (d: ExtractDeclaration) =>
         [...new Set(d.copies ?? [])].flatMap((target) => {
            const declaration = named.get(target);
            return declaration ? [{ target, declaration }] : [];
         });
      const own = new Map<
         ExtractDeclaration,
         Awaited<ReturnType<typeof ownOf>>
      >();
      const under = new Set(declared);
      // The loop goes on into what it adds.
      for (const d of under) {
         own.set(d, await ownOf(d));
         for (const { declaration } of copiedBy(d)) under.add(declaration);
      }
      const reached = new Map<ExtractDeclaration, Set<ExtractDeclaration>>();
      /** Every extract under `d`, at any depth. */
      const reachOf = (d: ExtractDeclaration) => {
         let reach = reached.get(d);
         if (!reach) {
            reach = new Set(copiedBy(d).map((each) => each.declaration));
            for (const each of reach) {
               for (const { declaration } of copiedBy(each)) {
                  reach.add(declaration);
               }
            }
            reached.set(d, reach);
         }
         return reach;
      };
      /**
       * The extracts directly under `d`: not one that another of them is built
       * over, whose address that one has already (the scan lists every extract
       * under one that reads by name). One that reads `d` back is in a cycle
       * with it, which the load refuses: it is left out, so every address is
       * still made.
       */
      const directlyUnder = (d: ExtractDeclaration) => {
         const below = copiedBy(d).filter(
            ({ declaration }) =>
               declaration !== d && !reachOf(declaration).has(d),
         );
         return below.filter(
            ({ declaration }) =>
               !below.some(
                  (other) =>
                     other.declaration !== declaration &&
                     reachOf(other.declaration).has(declaration) &&
                     !reachOf(declaration).has(other.declaration),
               ),
         );
      };
      // A refused extract has no address; its readers compile to a name
      // no build writes, and fail SOURCE_REFUSED (its own
      // extract-* finding).
      const addresses = new Map<ExtractDeclaration, string>();
      /** Made once for each: upstreams first, and none reads `d` back. */
      const addressOf = (d: ExtractDeclaration): string => {
         const known = addresses.get(d);
         if (known !== undefined) return known;
         const { refusals, identities, files, hashed } = own.get(d)!;
         const address =
            refusals.length > 0
               ? `${d.target.toLowerCase()}__xrefused`
               : extractPhysicalName({
                    environmentName: this.env.environmentName,
                    packageName: this.pkg.packageName,
                    declaration: hashed,
                    connectionIdentities: identities,
                    files,
                    upstreams: directlyUnder(d).map(
                       ({ target, declaration }) => ({
                          target,
                          address: addressOf(declaration),
                       }),
                    ),
                 });
         addresses.set(d, address);
         return address;
      };
      for (const d of declared) {
         const { refusals, filePatterns, readsFrom, originFinding } =
            own.get(d)!;
         const address = addressOf(d);
         // What its describe at load found of its origin (its state, or that
         // it cannot be reached) stands only where nothing refuses it.
         const refused = refusals.length > 0;
         targets.set(d.target.toLowerCase(), {
            declaration: d,
            declared: `${name}.${d.target}`,
            address,
            qualified: `${destination?.name ?? name}.${destination?.schema ?? "main"}.${address}`,
            ...(!refused && originFinding
               ? { originState: originFinding }
               : {}),
            readsFrom,
            ...(refused ? { unaddressable: refusals[0] } : {}),
            ...(filePatterns.length > 0 ? { packageFiles: filePatterns } : {}),
         });
      }
      const key = JSON.stringify([
         destination?.name ?? null,
         destination?.schema ?? null,
         [...targets.values()]
            .map((t) => [
               t.declaration.target.toLowerCase(),
               t.address,
               // A binding outliving an origin-state finding is another binding.
               t.originState?.message ?? "",
               ...(t.declaration.refusedAlone
                  ? [t.declaration.refusedAlone.message]
                  : []),
            ])
            .sort(),
      ]);
      let byKey = this.bound.get(managed);
      if (!byKey) {
         byKey = new Map();
         this.bound.set(managed, byKey);
      }
      const isApart = this.boundApart.has(s);
      const boundKey = isApart ? `apart ${key}` : key;
      const known = byKey.get(boundKey);
      if (known) return remember(known);
      // Its own preimage, kept: a connection digest the compiler's BuildID reads.
      const digest = `extract:${short(
         sha256Hex(
            canonicalJson([
               this.env.environmentName,
               this.pkg.packageName,
               key,
               managed.getDigest(),
            ]),
         ),
         32,
      )}`;
      const bound = new ExtractBoundConnection({
         name,
         managed,
         env: this.env,
         packageName: this.pkg.packageName,
         destination,
         ...(unreachable ? { unreachable } : {}),
         targets,
         digest,
         predictor: this.predictor,
         compile: (d) => this.compile(d, s),
         ...(!isApart && { refusedNow: (d) => this.refusedNow(d, s) }),
         originDialect: async (connection) =>
            (await this.base(connection).catch(() => undefined))?.dialectName,
         // A load that describes nothing leaves it to the check.
         originEncoding: async (connection) =>
            this.describesOnLoad ? this.originEncoding(connection) : undefined,
         manifestEntries: () => this.manifestEntries(),
         places: () => this.places(),
         notices: (d, notices) => this.notice(d, notices),
         outlasted: (d, finding) => this.outlast(d, finding),
         upstreamRefusals: () => this.upstreamRefusals(),
         copyCheck: (declared) => this.copyChecks(declared),
         originFindings: (address) => this.originFindings.get(address),
      });
      byKey.set(boundKey, bound);
      // Addresses are computable from the model, so naming them leaks
      // nothing; isolation rests on the scope checks, not on the name.
      for (const t of targets.values()) {
         logger.info("Extract target bound", {
            environmentName: this.env.environmentName,
            packageName: this.pkg.packageName,
            target: t.declared,
            address: t.address,
            table: t.qualified,
            ...(t.unaddressable ? { refused: t.unaddressable.code } : {}),
            ...(unreachable ? { unreachable } : {}),
         });
      }
      return remember(bound);
   }

   /**
    * Run `fn`, a main-thread compile of the package with `overlay` in place
    * of (or beside) its files on disk, against the targets that text
    * declares: a what-if binds its own edit, never the served models'.
    */
   async withWhatIf<T>(
      overlay: ReadonlyMap<string, string>,
      /** Told, once it is done, which extracts could not be checked. */
      fn: (unchecked: () => UncheckedExtract[]) => Promise<T>,
   ): Promise<T> {
      const unchecked = new Map<string, UncheckedExtract>();
      const check = () => fn(() => [...unchecked.values()]);
      return uncheckedExtracts.run(unchecked, () =>
         checkOpens.run(new Map(), () =>
            inOneOperation(async () => {
               return schemaWaits.run(newSchemaWaits(), async () => {
                  const scan = await this.scan(overlay, true);
                  // A what-if's queries are checked against its own targets' copies.
                  await this.readShapes(scan);
                  return whatIf.run({ binder: this, scan }, check);
               });
            }),
         ),
      );
   }

   /**
    * The files `scan` re-roots, as a compile reads them: each declaring
    * file's text (from `overlay` when held there, else the disk) with every
    * named query and query-shaped source target it declares answered from
    * its target's table (`ExtractDeclaration.reroot`). Never written to disk.
    */
   async rerootedFiles(
      scan: ExtractScan,
      /** The re-roots put in; the others' targets stay as written. */
      only: (edit: TextEdit) => boolean = () => true,
      /** The others are each as an extract that copies it reads it ({@link ExtractDeclaration.reroot}), carrying nothing. */
      carry: ReadonlySet<ExtractDeclaration> = new Set(scan.declarations),
   ): Promise<{ modelPath: string; source: string }[]> {
      if (!translationScope.getStore()?.open) {
         return inOneOperation(() => this.rerootedFiles(scan, only, carry));
      }
      // What each copy holds, for the checks a query's call of a target is
      // held to and the load's warnings.
      await this.readShapes(scan);
      await this.assertModelRefinements(scan);
      // Each target's re-root, carrying what its output looks like live.
      const carried = new Map<TextEdit, TextEdit>();
      const yielder = createEventLoopYielder();
      for (const d of scan.declarations) {
         await yielder.maybeYield();
         if (!d.reroot || !carry.has(d)) continue;
         const text = scan.texts?.get(d.modelPath);
         if (text === undefined) continue;
         const reroot = await this.copyReroot(d, scan, text);
         if (reroot !== undefined) carried.set(d.reroot, reroot);
      }
      const out: { modelPath: string; source: string }[] = [];
      const paths = new Set([
         ...(scan.rewrites?.keys() ?? []),
         // A file whose storage= declarations were rewritten compiles as
         // rewritten, re-rooted or not.
         ...(scan.originals?.keys() ?? []),
      ]);
      for (const modelPath of paths) {
         const edits = (scan.rewrites?.get(modelPath) ?? [])
            .filter(only)
            .map((e) => carried.get(e) ?? e);
         // The text the scan read, so what is re-rooted is what was scanned.
         let text = scan.texts?.get(modelPath);
         if (
            text === undefined ||
            (edits.length === 0 && !scan.originals?.has(modelPath))
         ) {
            continue;
         }
         const before = text;
         // What is added past the file's end moves no line.
         const appended = edits
            .filter((e) => e.start === before.length)
            .reduce((n, e) => n + newlines(e.text), 0);
         for (const e of [...edits].sort((a, b) => b.start - a.start)) {
            text = text.slice(0, e.start) + e.text + text.slice(e.end);
         }
         // A view target is identified by where its name is: a re-root that
         // moved a line would leave its calls unrecognised, so it fails the
         // compile rather than run one live.
         if (newlines(text) !== newlines(before) + appended) {
            throw new Error(
               `${modelPath}: re-rooting its extract targets would move its lines`,
            );
         }
         out.push({ modelPath, source: text });
      }
      return out;
   }

   /** A compile's connections under `scan`: its bound ones, else the package's own. */
   connectionsFor(scan: ExtractScan): LookupConnection<Connection> {
      return {
         lookupConnection: async (name?: string) =>
            (name !== undefined && name !== "duckdb"
               ? await this.lookup(name, scan)
               : undefined) ?? this.base(name),
      };
   }

   /**
    * {@link connectionsFor}, for the binder's own compiles of its extracts'
    * queries: what the version's contract holds is answered from it.
    */
   private compileConnections(scan: ExtractScan): LookupConnection<Connection> {
      const readAt = this.originsReadAt.get(scan);
      return {
         lookupConnection: async (name?: string) => {
            const bound =
               name !== undefined && name !== "duckdb"
                  ? await this.lookup(name, scan)
                  : undefined;
            const { capture } = this.env;
            if (bound) return capture?.answered(bound) ?? bound;
            const origin = await this.answeredBase(name);
            return this.waitedFor(
               readAt === undefined || capture
                  ? origin
                  : readSince(origin, readAt),
            );
         },
      };
   }

   /** `connection` for a compile, which waits for it no longer than its load or check does. */
   private waitedFor(connection: Connection): Connection {
      return connection instanceof ExtractBoundConnection
         ? connection
         : (schemaWaits.getStore()?.reading(connection) ?? connection);
   }

   /** What each scan waited for: its load's texts wait for the same databases, and not again. */
   private readonly waitsOf = new WeakMap<ExtractScan, SchemaWaits>();

   /**
    * When each scan of a refreshing load (a publish, a reload) began: its
    * extracts' own queries compile here, not on the worker that refetches
    * what the models read, and a connection remembers a table's columns.
    */
   private readonly originsReadAt = new WeakMap<ExtractScan, number>();

   /**
    * {@link connectionsFor}, for a compile of a whole file as written: the
    * contract answers an extract connection's tables too, as in a load's own.
    */
   private liveConnections(scan: ExtractScan): LookupConnection<Connection> {
      const bound = this.connectionsFor(scan);
      return {
         lookupConnection: async (name?: string) => {
            const connection = await bound.lookupConnection(name);
            const has = this.answeredFile(connection);
            return connection instanceof ExtractBoundConnection
               ? (has ?? connection)
               : this.waitedFor(has ?? connection);
         },
      };
   }

   /**
    * Connection `name` for a compile of the package's files as they are
    * written. A capture and a contract have a managed database's own tables
    * under the names that the bound connection gives them, so it is asked.
    */
   private async answeredAsWritten(
      name: string | undefined,
      scan: ExtractScan,
   ): Promise<Connection> {
      if (name !== undefined && name !== "duckdb") {
         const bound = await this.lookup(name, scan);
         const has = bound && this.answeredFile(bound);
         if (has) return has;
      }
      return this.waitedFor(await this.answeredBase(name));
   }

   /**
    * `connection` as the capture, or else the contract, answers it for a whole
    * file; undefined with neither. An extract's target is no input, so no
    * contract holds one: its bound connection answers it, as it does in a
    * capture.
    */
   private answeredFile(connection: Connection): Connection | undefined {
      const { capture, answered } = this.env;
      if (capture) return capture.answered(connection);
      const has = answered?.(connection);
      if (!has || !(connection instanceof ExtractBoundConnection)) return has;
      return withSchemaReads(has, {
         sql: (sentence, options) => readSqlSchema(has, sentence, options),
         tables: async (tables, options) => {
            const entries = Object.entries(tables);
            const of = (targets: boolean) =>
               Object.fromEntries(
                  entries.filter(
                     ([, path]) => connection.namesTarget(path) === targets,
                  ),
               );
            const [held, targets] = await Promise.all([
               readTableSchemas(has, of(false), options),
               readTableSchemas(connection, of(true), options),
            ]);
            return {
               schemas: { ...held.schemas, ...targets.schemas },
               errors: { ...held.errors, ...targets.errors },
            };
         },
      });
   }

   /** Connection `name`, unbound, for a compile of the package's own text. */
   private async answeredBase(name?: string): Promise<Connection> {
      const { capture, answered, standIn } = this.env;
      const connection =
         (name !== undefined && standIn?.(name)) || (await this.base(name));
      if (!capture) return answered?.(connection) ?? connection;
      // No extract reads a managed database's own tables (`unchainedRead`). The
      // rest of the file may, and its save has them from the bound connection,
      // under other names.
      return managedSchemasOf(connection)
         ? connection
         : capture.answered(connection);
   }

   /**
    * The bound connection of each managed connection the served scan
    * extracts into, by name.
    */
   private async boundConnections(
      scan: ExtractScan,
      /** What waits for the lookup of each. */
      inTime = (_name: string, found: Promise<Connection | undefined>) => found,
   ): Promise<Map<string, ExtractBoundConnection>> {
      const out = new Map<string, ExtractBoundConnection>();
      for (const name of new Set(scan.declarations.map((d) => d.connection))) {
         const bound = await inTime(name, this.lookup(name, scan));
         if (bound instanceof ExtractBoundConnection) out.set(name, bound);
      }
      return out;
   }

   /**
    * Every extract the served models declare, as its build plan carries it
    * (`PlannedExtract`): its address, destination, compiled SQL and output
    * columns, the package's extracts it reads (a chained extract, whose SQL
    * names their addresses until a build renames them), and why it was
    * refused at load, when it was. None is left out: a run drops the copy of
    * an extract the plan does not hold, as one the package no longer declares.
    * One whose query cannot be compiled now is refused as undecided, with why.
    */
   async planExtracts(): Promise<PlannedExtract[]> {
      if (!translationScope.getStore()?.open) {
         return inOneOperation(() => this.planExtracts());
      }
      if (this.env.comparedLater) throw notCompared(this.pkg.packageName);
      const scan = await this.current();
      const limits = new ExtractPlanWaits(
         (d) =>
            new Set(
               [...withCopied(d, scan)].flatMap((o) => o.readsConnections),
            ),
         this.lateReads,
         this.lateComparisons,
      );
      // Without where its extracts go there is no plan to give, and one that
      // left them out would drop their copies: it fails, and the plan in force
      // stays. The first that never opens ends it, so one limit is lost.
      const bound = await this.boundConnections(scan, (name, found) =>
         new DescribeDeadline(DEFAULT_DESCRIBE_TIMEOUT_MS).bound(name, found),
      );
      // The late ones first, each in its turn: whether one answers now is then
      // known to every step below, and no step waits for it again.
      for (const d of limits.lateOnes(scan.declarations)) {
         await limits
            .ownRead(d, () => this.compile(d, scan))
            .catch(() => undefined);
      }
      const all: {
         target: BoundTarget;
         refusal?: ExtractRefusal;
         /** An origin that could not be described, refusing it while nothing is bound. */
         undescribed?: ExtractRefusal;
      }[] = [];
      const destinationOf = new Map<string, ExtractDestination | undefined>();
      const entries = this.manifestEntries();
      for (const connection of bound.values()) {
         // A finding about what the origin holds, with no generation bound,
         // refuses the extract alone (`loadOutcome`), and nothing builds it
         // until a load no longer finds it. An origin that could not be
         // described is built once it answers.
         const verdicts = (
            await connection.loadVerdicts(entries, limits)
         ).filter(
            (v) =>
               v.finding &&
               loadOutcome(v.finding, v.generationBound) === "refused",
         );
         const refusedAlone = new Map(
            verdicts
               .filter((v) => !UNDESCRIBED_CODES.has(v.finding!.code))
               .map((v) => [v.declaration, v.finding!]),
         );
         const undescribedAlone = new Map(
            verdicts
               .filter((v) => UNDESCRIBED_CODES.has(v.finding!.code))
               .map((v) => [v.declaration, v.finding!]),
         );
         for (const t of await connection.boundTargets(limits)) {
            const refusal = t.refusal ?? refusedAlone.get(t.target.declaration);
            const undescribed = undescribedAlone.get(t.target.declaration);
            all.push({
               target: t.target,
               ...(refusal ? { refusal } : {}),
               ...(undescribed ? { undescribed } : {}),
            });
            destinationOf.set(t.target.address, connection.destination);
         }
      }
      // What each copy holds, which a query's checks ask for. A version compiled
      // before has made its texts, so nothing else reads it. An origin that
      // never answers must not hold the plan here either, nor the next plan,
      // which would wait for the same texts. They read every extract's origin,
      // so none is made while one is silent.
      if (!limits.meetsSilence(scan.declarations)) {
         await limits
            .texts()
            .bound("the package's extracts", this.textsForPlan(scan))
            .catch(() => undefined);
      }
      const planned: PlannedExtract[] = [];
      this.meetsOutage = false;
      const yielder = createEventLoopYielder();
      // One a load could not compare with its live query is compared now. One
      // still not compared is not built, which hides no other refusal.
      const mismatched: RefusedAlone = new Map();
      const unanswered: RefusedAlone = new Map();
      const toCompare = limits.toCompare(
         all,
         ({ target }) => target.declaration,
         scan.declarations,
      );
      for (const { target, refusal } of toCompare) {
         const d = target.declaration;
         if (withholdsCopy(refusal) || this.matchesLive.has(d)) continue;
         await yielder.maybeYield();
         const mismatch =
            this.differsFromLive.get(d) ??
            (await this.liveMismatch(d, scan, limits));
         if (!mismatch) continue;
         if (decidedAgainst(mismatch)) {
            mismatched.set(d, mismatch);
            this.differsFromLive.set(d, mismatch);
         } else {
            unanswered.set(d, mismatch);
         }
      }
      refuseCopies(scan.declarations, mismatched);
      refuseCopies(scan.declarations, unanswered);
      for (const { target, refusal: held, undescribed } of all) {
         await yielder.maybeYield();
         const d = target.declaration;
         let compiled: CompiledExtractQuery | undefined;
         // Whether only its origin, which does not answer, keeps it unread.
         let silent = false;
         let noAnswer = false;
         let unreadWhy: string | undefined;
         let unreadInput: string | undefined;
         // An origin that never answers must not hold the plan: it is made
         // again only once this one ends.
         const inTime = <T>(work: () => Promise<T>) => limits.ownRead(d, work);
         try {
            compiled = await inTime(() => this.compile(d, scan));
         } catch (err) {
            compiled = undefined;
            silent = unansweredByOrigin(err);
            noAnswer = notReached(err);
            unreadWhy = unreadWhat(err);
            unreadInput = unreadInputOf(err);
            logger.debug(
               "An extract target's query did not compile for the plan",
               {
                  packageName: this.pkg.packageName,
                  sourceName: d.sourceName,
                  code: errorCodeOf(err),
               },
            );
         }
         const waits = unanswered.get(d);
         const decided: ExtractRefusal | undefined =
            (withholdsCopy(held) ? held : mismatched.get(d)) ??
            (withholdsCopy(waits) ? waits : held) ??
            (compiled ? waits : undefined);
         const sql = compiled
            ? await inTime(() => this.buildSqlOf(d, scan)).catch(
                 (err: unknown) => {
                    silent = unansweredByOrigin(err);
                    noAnswer = notReached(err);
                    unreadWhy = unreadWhat(err);
                    unreadInput = unreadInputOf(err);
                    return undefined;
                 },
              )
            : undefined;
         // One whose origin could not describe it is planned for a build while
         // its query compiles. Without its SQL nothing can build it now.
         const refusal: ExtractRefusal | undefined =
            decided ??
            (sql === undefined
               ? {
                    ...(undescribed ?? {
                       code: noAnswer
                          ? "extract-origin-unreachable"
                          : "extract-origin-incompatible",
                       message: `${d.queryName} cannot be built now: ${unreadWhy}`,
                    }),
                    undecided: "build",
                 }
               : undefined);
         // Which arguments it reads its sources with, and which extracts, is
         // then not known from its SQL.
         if (silent) this.meetsOutage = true;
         const unread = sql === undefined && !decidedAgainst(refusal);
         const argumentsUnread =
            unread && passesAnArgument(d)
               ? silent
                  ? "origin"
                  : "query"
               : undefined;
         const copiesUnread = unread && d.copies?.length ? d.copies : undefined;
         const lower = (sql ?? "").toLowerCase();
         const upstreams = all.filter(
            (u) =>
               u.target !== target &&
               !u.target.unaddressable &&
               lower.includes(u.target.address),
         );
         const originConnection = compiled?.connectionName ?? d.connection;
         const origin = await inTime(() => this.base(originConnection)).catch(
            () => undefined,
         );
         const destination = destinationOf.get(target.address);
         const window = d.freshnessWindow
            ? freshnessWindowSeconds(d.freshnessWindow)
            : undefined;
         const max = d.freshnessMax
            ? freshnessWindowSeconds(d.freshnessMax)
            : undefined;
         planned.push({
            sourceEntityId: target.address,
            sourceID: mkSourceID(d.queryName, d.modelPath),
            target: target.declared,
            connection: d.connection,
            table: d.target,
            address: target.address,
            queryName: d.queryName,
            targetKind: d.targetKind,
            ...(d.sourceName ? { sourceName: d.sourceName } : {}),
            ...(d.viewName ? { viewName: d.viewName } : {}),
            ...(!d.sourceName && compiled?.runTargetSource
               ? { runTargetSource: compiled.runTargetSource }
               : {}),
            label: targetLabel(d),
            modelPath: d.modelPath,
            line: d.at.line,
            ...(destination ? { destination: { ...destination } } : {}),
            originConnection,
            originDialect: origin?.dialectName ?? "",
            sql: sql ?? "",
            columns: fieldColumns(compiled?.fields ?? []),
            ...(compiled?.view && this.env.columnsCarried
               ? { carries: this.env.columnsCarried(compiled.view) }
               : {}),
            upstreams: upstreams.map((u) => u.target.declared.toLowerCase()),
            upstreamAddresses: Object.fromEntries(
               upstreams.map((u) => [
                  u.target.declared.toLowerCase(),
                  u.target.address,
               ]),
            ),
            reads: readsOf(d),
            ...(queryExpressionOf(d)
               ? { queryExpression: queryExpressionOf(d) }
               : {}),
            ...(compiled ? await this.viewReadsOf(d, scan) : {}),
            ...(compiled ? await this.inputsOf(d, scan) : {}),
            ...(compiled?.view ? argumentReadsIn(d, compiled.view) : {}),
            ...(compiled?.view?.modelDef
               ? {
                    sourceReads: sourceReadsOf(
                       compiled.view,
                       compiled.view.modelDef,
                    ),
                 }
               : {}),
            ...(argumentsUnread
               ? { argumentsUnread, ...(unreadWhy ? { unreadWhy } : {}) }
               : {}),
            ...(copiesUnread ? { copiesUnread: [...copiesUnread] } : {}),
            ...(d.incrementalBuild
               ? {
                    incremental: plannedIncremental(
                       d.incrementalBuild,
                       fieldColumns(compiled?.fields ?? []),
                    ),
                 }
               : {}),
            ...(window !== undefined
               ? {
                    freshnessWindow: d.freshnessWindow,
                    freshnessWindowSeconds: window,
                 }
               : {}),
            ...(max !== undefined ? { freshnessMaxSeconds: max } : {}),
            ...(d.packageWindowMax
               ? { packageWindowMax: { ...d.packageWindowMax } }
               : {}),
            exactCompare: [...d.exactCompare],
            ...(d.queryMetadata
               ? { queryMetadata: { ...d.queryMetadata } }
               : {}),
            ...(target.packageFiles
               ? { packageFiles: [...target.packageFiles] }
               : {}),
            readsFrom: { ...target.readsFrom },
            ...(refusal
               ? {
                    refusal: {
                       code: refusal.code,
                       // As a scan that was saved holds it.
                       message: redactSecrets(refusal.message),
                       ...(refusal.why ? { why: refusal.why } : {}),
                       ...(!decided && unreadInput
                          ? { detail: `it reads ${unreadInput}` }
                          : {}),
                       ...(refusal.fix ? { fix: refusal.fix } : {}),
                       ...(refusal.undecided
                          ? { undecided: refusal.undecided }
                          : {}),
                    },
                 }
               : {}),
         });
      }
      this.metOutage = this.meetsOutage;
      return planned.sort((a, b) =>
         a.target < b.target ? -1 : a.target > b.target ? 1 : 0,
      );
   }

   /** Each extract target the served models declare, as this replica serves it now (`/status`). */
   async statuses(): Promise<components["schemas"]["ExtractStatus"][]> {
      const scan = await this.current();
      const out: components["schemas"]["ExtractStatus"][] = [];
      for (const connection of (await this.boundConnections(scan)).values()) {
         out.push(...(await connection.statuses()));
      }
      return out.sort((a, b) =>
         a.target < b.target ? -1 : a.target > b.target ? 1 : 0,
      );
   }

   /** The extract query compiled on its own, from its declaration's text. */
   /**
    * The tables an extract's compiled query reads, and the views it reaches, by
    * declaring source and file (model/ir/extract_view_reads.ts); none when its model cannot be read here.
    */
   private async viewReadsOf(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<Pick<PlannedExtract, "viewReads" | "tableReads">> {
      try {
         const model = modelDefOf(await this.ownTextModel(d, scan).getModel());
         const tableReads = sourceColumnReads(
            new ColumnReads(),
            model,
            d.compileQueryName,
         )
            .filter((read) => read.kind === "table")
            .map((read) => ({
               connectionName: read.connectionName,
               table: read.handle,
               columns: read.columns,
               ...(read.columns === "all"
                  ? { tableColumns: tableColumnsOf(model.contents, read) }
                  : {}),
            }));
         const reads = viewReadsOf(
            model.contents as Record<string, unknown>,
            d.compileQueryName,
         );
         if (!reads) return { tableReads };
         const fileOf = new Map(d.ancestors.map((a) => [a.name, a.modelPath]));
         return {
            tableReads,
            viewReads: reads.flatMap((r) => {
               const modelPath = fileOf.get(r.source);
               return modelPath === undefined ? [] : [{ ...r, modelPath }];
            }),
         };
      } catch {
         return {};
      }
   }

   /** The inputs an extract's own query reaches; absent when its model cannot be read here, so a build counts them as unchecked. */
   private async inputsOf(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<Pick<PlannedExtract, "inputs">> {
      try {
         const model = await this.ownTextModel(d, scan).getModel();
         const reads = new ColumnReads();
         reads.addSource(modelDefOfModel(model), d.compileQueryName);
         return {
            inputs: [
               ...new Set(
                  [...reads.inputs.values()].map((read) =>
                     inputKey(read.connectionName, read.handle),
                  ),
               ),
            ],
         };
      } catch {
         return {};
      }
   }

   private async compile(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<CompiledExtractQuery> {
      const model = this.ownTextModel(d, scan);
      const { capture } = this.env;
      if (capture) capture.compiled(modelDefOfModel(await model.getModel()));
      return compileOwnQuery(model, d.compileQueryName);
   }

   /**
    * The SQL an extract's build runs: the query's bare `SELECT`, the rows
    * its table holds, compiled as Malloy compiles a persisted query's
    * (`PersistSource`), never the SQL a query runs to answer a caller,
    * which a dialect may wrap in a final stage (Postgres returns each row
    * as one JSON column) and may bound by a default row limit.
    */
   private async buildSqlOf(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<string> {
      return buildSQL(declaredBuild(await this.buildSourceOf(d, scan)));
   }

   /** The source `d`'s build runs: its query, wrapped. */
   private async buildSourceOf(
      d: Pick<
         ExtractDeclaration,
         "compileText" | "compileQuery" | "compileQueryName"
      >,
      scan: ExtractScan,
   ): Promise<PersistSource> {
      return buildSourceOver(this.ownTextModel(d, scan), d.compileQueryName);
   }

   /**
    * `d`'s re-root (`d.reroot`), carrying what its output looks like live:
    * each output in order, with the notes it carries as written (render
    * tags, labels, docs, classes; {@link carriedNote}; a hand-written
    * extract's only) and its timeframe,
    * and a named query's final ordering. A named query's or a query-shaped
    * source's replaces the expression it re-roots in as many line breaks,
    * so no later line moves, dropping the notes when they need more. A view
    * target's generated query is added past the file's end, where its notes
    * move no line, unless the file calls it, when it stays after its
    * source's statement, on one line, without them. Where the notes do not
    * say an output's classes, its stage holds them ({@link classesMarker}).
    * When `d`'s query does not compile here its readers' compile reports
    * why, and its outputs' classes are unknown.
    */
   private async copyReroot(
      d: ExtractDeclaration,
      scan: ExtractScan,
      fileText: string,
   ): Promise<TextEdit | undefined> {
      if (!d.reroot) return undefined;
      let compiled: CompiledExtractQuery;
      try {
         compiled = await this.compile(d, scan);
      } catch {
         this.noteTextsLack();
         return unreadReroot(d);
      }
      const live = await this.outputsAsWritten(d, scan);
      // A call of a named query target answers with the drill metadata
      // live gives it (extract_result_metadata.ts).
      if (live?.call && d.targetKind === "query") {
         this.liveCalls.set(d, live.call);
      }
      const outputs = compiled.fields.map((f) => ({
         name: f.name,
         notes: live?.notes.get(f.name) ?? [],
         timeframe: retruncation(f, compiled.queryTimezone),
      }));
      // malloy-text: the declaration's own connection and target, each an identifier (extract-into-invalid)
      const table = `${d.connection}.table('${d.target}')`;
      const reroot = d.targetKind === "source" ? "" : `; ${rerootMarker(d)}`;
      /** The marker, with the classes that the notes do not say. */
      const marker = (withNotes: boolean) => {
         const classes = live?.classes(withNotes) ?? UNKNOWN_CLASSES;
         return classes.size > 0
            ? `${reroot}; ${classesMarker(classes)}`
            : reroot;
      };
      const orderBy = d.targetKind === "query" ? orderByOf(compiled) : "";
      if (d.targetKind === "view") {
         const name = identifier(d.generatedQuery!);
         const called = (scan.rewrites?.get(d.modelPath) ?? []).some(
            (e) => e !== d.reroot && e.text === name,
         );
         if (called) {
            return {
               ...d.reroot,
               text: ` query: ${name} is ${copyStage(table, outputs, marker, orderBy, 0)}`,
            };
         }
         const at = fileText.length;
         return {
            start: at,
            end: at,
            text: `${fileText.endsWith("\n") || at === 0 ? "" : "\n"}query: ${name} is ${copyStage(table, outputs, marker, orderBy, Infinity)}\n`,
         };
      }
      const breaks = newlines(fileText.slice(d.reroot.start, d.reroot.end));
      const text = copyStage(table, outputs, marker, orderBy, breaks);
      return { ...d.reroot, text: text + "\n".repeat(breaks - newlines(text)) };
   }

   /**
    * Each output of `d`'s target as live gives it, run as written over the
    * file the scan read (its notes kept, never re-rooted): `run: q`,
    * `run: s -> v`, or `run: s -> { select: * }`, whose outputs carry `s`'s
    * fields' notes. Its notes are those a copy's output may carry
    * ({@link carriedNote}), each as Malloy source ({@link noteSource}); its drill
    * metadata is Malloy's ({@link liveCallOf}).
    * Undefined, with a warning in the log, when it does not compile here.
    */
   private async outputsAsWritten(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<
      | {
           notes: Map<string, string[]>;
           /** What the notes, where the copy has them, do not say of the outputs' classes. */
           classes(withNotes: boolean): CopiedClassesByOutput;
           call?: LiveCall;
        }
      | undefined
   > {
      const run =
         d.targetKind === "query"
            ? `run: ${identifier(d.queryName)}`
            : d.targetKind === "view"
              ? `run: ${identifier(d.sourceName!)} -> ${identifier(d.viewName!)}`
              : `run: ${identifier(d.sourceName!)} -> { select: * }`;
      const held = this.translationsOf(scan);
      held.asWritten ??= this.writtenFiles(scan, {
         lookupConnection: (name) => this.answeredAsWritten(name, scan),
      });
      const model = this.writtenModel(held.asWritten, d);
      try {
         const asWritten = model.loadQuery(run);
         const { prepared, query, itself, overCopies } = await compileFacts(
            asWritten,
         ).then(
            (prepared) => ({
               prepared,
               query: asWritten,
               // A source target is read through a query of its own.
               itself: d.targetKind !== "source",
               overCopies: false,
            }),
            (error) => this.outputsOverCopies(d, scan, run, error),
         );
         const view = await readPreparedQuery(query);
         const fields = (
            prepared.resultExplore.structDef as { fields: readonly FieldDef[] }
         ).fields;
         // Over a copy, a drill would run on the copy.
         const call = overCopies ? undefined : liveCallOf(prepared);
         const notes = new Map(
            fields.map((f) => [
               f.name,
               new Annotations(f.annotations)
                  .texts()
                  .filter(carriedNote)
                  .map(noteSource),
            ]),
         );
         const own = itself ? view : (readSourceQuery(view) ?? view);
         return {
            notes,
            classes: (withNotes) =>
               classesForCopy(
                  view.modelDef,
                  own as IrQuery,
                  new Set(withNotes ? notes.keys() : []),
               ),
            ...(call ? { call } : {}),
         };
      } catch (error) {
         this.noteTextsLack();
         // Not a refusal: the copy answers the same rows, without these notes.
         logger.warn(
            "An extract's query did not compile as written, so its copy has no labels or docs, and its classes are unknown",
            {
               environmentName: this.env.environmentName,
               packageName: this.pkg.packageName,
               modelPath: d.modelPath,
               target: `${d.connection}.${d.target}`,
               reason: callerVisibleText(
                  errMessage(error),
                  nodePath.resolve(this.pkg.packagePath),
               ),
            },
         );
         return undefined;
      }
   }

   /**
    * `d`'s target where its file joins a target to another connection, and so
    * compiles only over copies, which hold no notes: its own query as the
    * file has it, notes included, over the copies of the others. Those that it
    * copies stay as written, for their notes, unless such a join is on one: then
    * they are read from their copies, which carry them.
    */
   private async outputsOverCopies(
      d: ExtractDeclaration,
      scan: ExtractScan,
      run: string,
      asWritten: unknown,
   ): Promise<{
      prepared: CompileFacts;
      query: QueryMaterializer;
      /** Whether `query` is the target's own query, not one over it. */
      itself: boolean;
      overCopies: boolean;
   }> {
      const text = scan.texts?.get(d.modelPath);
      if (text === undefined || !d.reroot) throw asWritten;
      // malloy-text: the author's own query, as the scanned file has it
      const own =
         d.targetKind === "view"
            ? run
            : `run: ${text.slice(d.reroot.start, d.reroot.end)}`;
      const copied = new Set(withCopied(d, scan));
      copied.delete(d);
      for (const overCopies of copied.size > 0 ? [false, true] : [false]) {
         try {
            const files = await this.filesOverCopies(
               scan,
               new DescribeDeadline(
                  DEFAULT_DESCRIBE_TIMEOUT_MS + ALL_SILENT_MS,
               ),
               d.queryName,
               overCopies ? new Set() : copied,
               overCopies ? copied : new Set(),
            );
            const query = this.writtenModel(files, d).loadQuery(own);
            const prepared = await compileFacts(query);
            return { prepared, query, itself: true, overCopies };
         } catch {
            // Over every copy next, or as the file as written failed.
         }
      }
      throw asWritten;
   }

   /** `d`'s declaring file's model in `written`, translated once. */
   private writtenModel(
      { runtime, files }: WrittenFiles,
      d: ExtractDeclaration,
   ): ModelMaterializer {
      return keptModel(files, d.modelPath, () =>
         runtime.loadModel(compileURL(d.modelPath)),
      );
   }

   /** `scan`'s files, each compiled as written, or as `texts` has it, over `connections`. */
   private writtenFiles(
      scan: ExtractScan,
      connections: LookupConnection<Connection>,
      texts: readonly { modelPath: string; source: string }[] = [],
   ): WrittenFiles {
      const root = nodePath.resolve(this.pkg.packagePath);
      return {
         runtime: new Runtime({
            urlReader: {
               readURL: async (url: URL) => {
                  const abs = nodePath.resolve(diskFile(root, url));
                  if (!abs.startsWith(root + nodePath.sep)) {
                     throw new Error(`${url} is not a package file`);
                  }
                  const modelPath = nodePath
                     .relative(root, abs)
                     .replace(/\\/g, "/");
                  // A file the scan did not read is read confined by realpath:
                  // a link in the package that leads out is refused unopened.
                  return (
                     texts.find((t) => t.modelPath === modelPath)?.source ??
                     scan.originals?.get(modelPath) ??
                     scan.texts?.get(modelPath) ??
                     readPackageURL(root, url)
                  );
               },
            },
            connections,
            // The scan's files cannot change under it, so an import
            // translated for one declaring file serves every other. Malloy's
            // own cache, not the load pool's `ModelCacheView`, which is built
            // over a load job's files; a hit re-reads the scan's texts from
            // memory and hashes them, small beside the translation it saves.
            cacheManager: new CacheManager(new InMemoryModelCache()),
         }),
         files: new Map(),
         fails: new Set(),
      };
   }
}

/** The classes of a copy whose query could not be read. */
const UNKNOWN_CLASSES: CopiedClassesByOutput = new Map([
   [EVERY_OUTPUT, { unknown: true }],
]);

/** `d`'s re-root as scanned, its outputs' classes unknown. */
function unreadReroot(d: ExtractDeclaration): TextEdit {
   const { text } = d.reroot!;
   // malloy-text: a `where:` over one string literal (classesMarker)
   const unknown = classesMarker(UNKNOWN_CLASSES);
   const end = text.lastIndexOf(" }");
   // malloy-text: the re-root as scanned, a table of the copy
   const table = text.trimEnd();
   // malloy-text: line breaks only
   const breaks = "\n".repeat(newlines(text));
   return {
      ...d.reroot!,
      text:
         d.targetKind === "source"
            ? `${table} -> { select: *; ${unknown} }${breaks}`
            : `${text.slice(0, end)}; ${unknown}${text.slice(end)}`,
   };
}

/** How many line breaks `text` holds. */
function newlines(text: string): number {
   return (text.match(/\n/g) ?? []).length;
}

/**
 * Whether a copy's output carries `note`, which its live output carries: a
 * note on a route that attaches to a dimension (a render tag, `#(doc)`,
 * `#(classification)`), or on an app's own route. Never one that directs a
 * build or a gate (`#@`, `#(rollup)`), which on a copy's output would be
 * misplaced, nor `#(column)`, which says how the extract builds the column
 * and is read from its text.
 */
function carriedNote(note: string): boolean {
   const route = publisherRouteOf(note);
   if (route === undefined || route === "column") return false;
   const spec = PUBLISHER_ROUTES[route];
   if (!spec) return true;
   return (
      !spec.reserved &&
      attachesToOf(route, note).placements.includes("dimension")
   );
}

/**
 * The timeframe a copy's output `field` is read back at, so it is typed as
 * live types it (`order_date.month`): its own, when re-truncating its stored
 * value gives that value back. A date's always does; a timestamp's only when
 * no time zone was set, since the copy holds it truncated in that zone and a
 * re-root truncates in UTC.
 */
function retruncation(
   field: FieldDef,
   queryTimezone: string | undefined,
): string | undefined {
   const timeframe = (field as { timeframe?: string }).timeframe;
   if (timeframe === undefined) return undefined;
   if (field.type === "date") return timeframe;
   return field.type === "timestamp" && queryTimezone === undefined
      ? timeframe
      : undefined;
}

/** A named query's final ordering, as an `order_by:` of its outputs; empty when it has none or one cannot be named. */
function orderByOf(compiled: CompiledExtractQuery): string {
   const order = (compiled.orderBy ?? []).map((o) => {
      const name =
         typeof o.field === "number"
            ? compiled.fields[o.field - 1]?.name
            : o.field;
      return name === undefined
         ? undefined
         : `${identifier(name)}${o.dir ? ` ${o.dir}` : ""}`;
   });
   return order.length > 0 && order.every((o) => o !== undefined)
      ? // malloy-text: each output by quoted name, and its direction
        ` order_by: ${order.join(", ")}`
      : "";
}

/**
 * The stage a re-root reads its copy through: `table -> { select: … }`,
 * each output in order, re-truncated to its timeframe, after its notes. A
 * note runs to the end of its line, so each takes one, and an output with
 * none shares the line before it. With more line breaks than `breaks`, the
 * notes are dropped.
 */
function copyStage(
   table: string,
   outputs: readonly { name: string; notes: string[]; timeframe?: string }[],
   marker: (withNotes: boolean) => string,
   orderBy: string,
   breaks: number,
): string {
   const stage = (withNotes: boolean) => {
      // malloy-text: each output by quoted name, re-truncated to its own timeframe
      const fields = outputs.map((o) => {
         const name = identifier(o.name);
         const field = o.timeframe ? `${name} is ${name}.${o.timeframe}` : name;
         return withNotes && o.notes.length > 0
            ? `\n${o.notes.join("\n")}\n${field}`
            : ` ${field}`;
      });
      // malloy-text: the copy's table, its outputs, their ordering, and the re-root's marker
      return `${table} -> { select:${fields.join(",")}${orderBy}${marker(withNotes)} }`;
   };
   const full = stage(true);
   return newlines(full) <= breaks ? full : stage(false);
}

/** Why each extract that is refused alone is. */
type RefusedAlone = Map<ExtractDeclaration, ExtractRefusal>;

/**
 * Why the plan refuses the extract into a target, whatever generation is
 * bound (`withheldFrom`, extract_stored_upstreams.ts). By target: a changed
 * connection moves its address before the extracts are planned again.
 */
type UpstreamRefusals = (declared: string) => ExtractRefusal | undefined;

/** The definitions `d` reads, as a plan carries them. */
function readsOf(d: ExtractDeclaration): NonNullable<PlannedExtract["reads"]> {
   return d.ancestors.map(({ name, modelPath, text }) => ({
      name,
      modelPath,
      text,
   }));
}

/** Adds to `refused` each of `declarations` that copies one it holds, at any depth. */
function refuseCopies(
   declarations: readonly ExtractDeclaration[],
   refused: RefusedAlone,
): void {
   for (let grew = true; grew; ) {
      grew = false;
      for (const d of declarations) {
         const held = withholds(refused.get(d));
         const upstream = [...refused.keys()].find(
            (u) =>
               withholds(refused.get(u)) > held &&
               d.copies?.includes(`${u.connection}.${u.target}`.toLowerCase()),
         );
         if (!upstream) continue;
         grew = true;
         const { code, message, undecided } = refused.get(upstream)!;
         refused.set(d, {
            code,
            ...(undecided ? { undecided } : {}),
            message: `${d.queryName} reads ${upstream.queryName}, an extract that is refused: ${message}`,
         });
      }
   }
}

/**
 * An extract query's expression, as a query statement runs it: its
 * definition's text (`<name> is <expression>`, token for token) without its
 * name. Undefined when the text does not start that way.
 */
function queryExpressionOf(
   d: Pick<ExtractDeclaration, "queryText">,
): string | undefined {
   const named = /^(?:`(?:[^`]|``)*`|[^\s`]+)\s+is\s+/i.exec(d.queryText);
   const expression = named ? d.queryText.slice(named[0].length).trim() : "";
   return expression.length > 0 ? expression : undefined;
}

/**
 * The describes of one scan, by {@link describeKey}, and whether the scan is
 * a compile check's (a what-if), which reuses the load's.
 */
interface Describes {
   whatIf: boolean;
   memo: Map<string, Promise<GeneratedDescription | undefined>>;
   /**
    * Each connection a describe opened in this scan, as the open went: one
    * open per connection, so a connection that does not answer is waited on
    * once, not once per extract.
    */
   opened: Map<string, Promise<Connection>>;
}

/**
 * What a describe asks of its origin, as one key: the connection, the
 * compiled query and its columns, and the target and comparisons it is
 * judged under. An extract whose text is unchanged asks the same.
 */
function describeKey(
   connection: string,
   query: { sql: string; columns: unknown },
   options: { file: string; target: unknown; exactCompare?: readonly string[] },
): string {
   return JSON.stringify([
      connection,
      query.sql,
      query.columns,
      options.file,
      options.target,
      options.exactCompare ?? [],
   ]);
}
