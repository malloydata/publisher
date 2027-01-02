// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What is known of a version's stored tables from its files and inputs alone, as
 * plain data for the version's own file: with it nothing is compiled when the
 * version is bound, served or listed.
 *
 * It is the version's build plan, made once where its models are compiled, over
 * connections that are nothing but a name and a dialect. So the plan's addresses
 * are handles: two sources have one handle exactly when they share a table, and
 * no table is named by one. What follows from settings or from a database is left
 * out: a table's real address, a connection's identity, type and whether it is
 * managed, and whether a schema to write to exists. Whoever binds the version
 * decides that, from `tables`, and what is refused with it.
 *
 * The load worker runs this: import nothing that opens a database.
 */

import {
   isSourceDef,
   type Connection,
   type Model,
   type ModelDef,
   type SourceDef,
} from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import type { components } from "../../../api";
import { sha256Hex } from "../../address/digest";
import type { StoredTableFacts } from "../../address/stored_facts";
import {
   indexFreshnessFactsOf,
   modelAnnotationFactsOf,
} from "../../core/annotations/annotation_facts";
import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import { COMPILE_ROOT, compileURL } from "../../core/compile_root";
import { collectEntryPointGates } from "../../governance/gate_classification";
import { givensOfGates } from "../../governance/protected_givens";
import { modelDefOfModel, sourceDefOf } from "../../model/ir/compiled_model";
import {
   sourceRenamed,
   sourceRunOver,
   structsReachedFrom,
} from "../../model/ir/source_graph";
import type { AccessReads } from "../domain/access_reads";
import { namesExtractAddress } from "../domain/extract_generation";
import type { IndexFreshnessFact } from "../domain/freshness_facts";
import type {
   IndexedDimension,
   IndexUpstreamsEntry,
} from "../domain/index_upstreams";
import type { PackagePlan } from "../domain/package_plan";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import type { StringReads } from "../domain/string_reads";
import {
   modelsOfTables,
   type ExtractReaderStoredSource,
   type StoredAddressPort,
} from "../domain/plan_input";
import { authorSqlCause } from "../domain/same_catalog_build";
import type { TargetContainer } from "../domain/target_containers";
import {
   isUnreadTable,
   upstreamTableKey,
   type UpstreamSchemaReading,
   type UpstreamTable,
} from "../domain/upstream_schemas";
import { addressSQL, type Untextable } from "./addressing";
import { type BuildModels, buildModelsOf } from "./build_models";
import {
   addAccessReads,
   collectModelBuildPlan,
   containersOfSource,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
   mergeBuildPlanParts,
   modelPlanArgs,
   planUpstreamTables,
   refusedFileOmissions,
   storedAddressInputsOf,
   tablesBuildsRead,
   type BuildPlanParts,
   type FinishedBuildPlan,
} from "./build_plan";
import { sourceIDsReached } from "../../model/ir/reached_sources";
import { gateJoinFreshnessWarnings } from "./gate_join_freshness";
import { refuseThroughFilesWarnings } from "./refuse_through_files";
import {
   declaredSourceIn,
   indexReaches,
   planStoresNothing,
} from "./index_upstreams";
import { newCrossFileCompanions } from "./materialize_compile";
import {
   planModelPersistedQueries,
   planModelPersistedViews,
} from "./persisted_view";
import {
   collectPlanDiagnostics,
   reportPlanFailedOnModel,
} from "./plan_diagnostics";
import {
   addKeyCheckInputs,
   emptyKeyCheckInputs,
   type KeyCheckInputs,
} from "./run_key_checks";
import { reachingSources, type ReachingSource } from "./string_reads";
import { storedTableFactsOf } from "./text_addresses";
import { reachableSourceIDs, SourceMap } from "../text/source_map";

export { refusingDeclarations } from "./refusing_declarations";
export { accessReadsOf, sourcesOverExtracts } from "./access_reads";
export { basesOfUnplanned } from "./source_bases";
export { type ReachingSource, stringReadsOf } from "./string_reads";

type FilePlanArgs = Omit<Parameters<typeof modelPlanArgs>[0], "malloyModel">;
type PackageWarning = components["schemas"]["PackageWarning"];

/** What of a plan follows from settings or a database, and `Set`s, which no save holds. */
type NotSaved =
   | "connectionDigests"
   | "connectionTypes"
   | "proxiedConnections"
   | "managedConnections"
   | "addresses"
   | "compilerKeys"
   | "missingContainers"
   | "databaseSourceEligibility";

/**
 * What stands here is judged before any refusal that follows from settings. Whoever
 * binds the version takes a table refused then out of `eligibility`, `indexes`,
 * `indexFreshness` and `warnings` too: none of them may speak of a table that is
 * never built.
 */
export interface StoredTables {
   /** Of each stored table that the models declare, also of one that the plan refuses. */
   connections: string[];
   /** Each `sourceEntityId` in it is a handle, never an address. */
   plan: Omit<PackagePlan<PackageAnnotationFinding>, NotSaved>;
   /** By handle, before a refusal that follows from settings. */
   eligibility: { eligible: string[]; refused: Record<string, string> };
   /**
    * By sourceID: each table of the plan, and each that the plan refused once its
    * address was known, for a refusal takes the address from every source that
    * shares it. Its fold is in `plan.tableFolds`.
    */
   tables: Record<string, StoredTable>;
   /** The stored tables each `#(index)` field's values are read from. */
   indexes: IndexUpstreamsEntry[];
   /** The `#(index)` fields, as the freshness checks read them. */
   indexFreshness: IndexFreshnessFact[];
   entryPoints: EntryPoint[];
   /**
    * By the path of a model file, what all its sources and queries read, as an
    * entry point's `reads` says it, and what those are written over in files that it
    * does not import: its model over the stored tables is made for all of these. A file
    * that reads none is not in it.
    */
   reached: Record<string, string[]>;
   readers: TableReader[];
   /**
    * The primary key of each source in the model files that declares one, by
    * sourceID: a table's key checks are found by it. Empty: nothing is stored.
    * No notebook is read, for none declares a stored table.
    */
   primaryKeys: Record<string, string>;
   /**
    * How to learn from a database how it compares the strings of each source that
    * reaches a stored table, by sourceID. A dialect that has nothing to ask of a
    * source is not in it.
    */
   strings: StringReads[];
   /** What the access rules of each source that reaches a stored table compare. */
   access: AccessReads[];
   /** The givens that a gate of the package reads, by their declared names, sorted. */
   gateGivens: string[];
   /**
    * What a gate reads through a join that a table holds, and what a `refuse`
    * declaration holds through files.
    */
   warnings: PackageWarning[];
}

interface StoredTable {
   /** What its address is made of, or why it has none. */
   address: StoredTableFacts | Untextable;
   /** Why a managed connection refuses to build it: it runs SQL its author wrote. */
   authorSql?: string;
   /**
    * The sourceIDs of the planned tables that its build reads, sorted. Absent: none.
    * `dependsOn` of the plan's builds also names a join that only a read applies.
    */
   builtOver?: string[];
   /** The digest of its SQL, where a table on another connection has the same. */
   sharedSql?: string;
   /** Where its `name=` puts it, which must exist before a build. */
   target?: TargetContainer;
   /** The datasets a BigQuery build reads, which must be in one location. */
   reads?: TargetContainer[];
}

/** A source or query that a file exports. */
interface EntryPoint {
   modelPath: string;
   name: string;
   /**
    * The sourceIDs it reads of those the plan stores or refuses, of the rollups'
    * bases, and of the sources that the stored views and queries run on.
    */
   reads: string[];
   /** A row-level access rule stands on it. */
   gated: boolean;
}

/**
 * A name in a model file, exported or not, imported or declared there, of a
 * source that has rollups or stored views, or of a stored query. So is another
 * name for a source with rollups (`source: b is a`). An extension of such a source
 * and a source that joins it are not named, nor is a stored query that a file imports
 * under another name, which is answered live.
 */
interface TableReader {
   modelPath: string;
   name: string;
   /** Absent on a query. */
   sourceID?: string;
   /** The source that a stored query runs on. Absent: the query declares it in place. */
   runsOn?: { sourceID: string; sourceName: string };
   /** The sourceIDs of those rollups, views or the query, of the plan's tables. */
   tables: string[];
}

/** A compiled model file, with what is known of it. */
export interface PlannedFile extends FilePlanArgs {
   /** The names it exports. */
   exports: readonly string[];
   sourceInfos: readonly Malloy.SourceInfo[];
   indexed: readonly IndexedDimension[];
}

/**
 * A table whose types the plan asks for. Mask its name where it is logged, as any
 * table's path.
 *
 * For a version published before 0.31.0 the caller gives the readings that its
 * contract holds, failed ones too, and reads now what the contract lacks, as a
 * load does. Without them a stored table is refused that a load would plan.
 */
export interface AskedTable extends UpstreamTable {
   /** No reading of it was made, or it failed. */
   untyped?: true;
   /** An extract of the version writes it, so it has no types: ask no database for it. */
   ofExtract?: true;
}

/** What the tables' addresses are made of, beside the models. */
interface AddressesGiven {
   /** The types a warehouse's catalog names. Undefined: none were read. */
   typesOf(table: UpstreamTable): UpstreamSchemaReading | undefined;
   /** Whether `table` is the target of an extract that the package declares. */
   isTarget(table: UpstreamTable): boolean;
   /** Asked only when something is stored, for the models that declare it. */
   addressFilesOf(
      models: readonly string[],
   ): Promise<Omit<StoredAddressPort, "connectionIdentity">>;
}

/**
 * Collects the parts of one version's plan, file by file, and answers what is made of
 * them: the facts for the version's file (`finish`) or, made `forBuilds`, the build
 * models for a run (`buildModels`).
 */
export class StoredTablesPlanner {
   private readonly parts = emptyBuildPlanParts();
   private readonly files: (PlannedFile & {
      malloyModel: Model;
      modelDef: ModelDef;
   })[] = [];
   private readonly crossFileCompanions = newCrossFileCompanions();
   /** What the planner reports, for the caller to log. */
   readonly diagnostics: PlanDiagnostic[] = [];
   /** Every table whose types `finish` asked for. */
   readonly asked: AskedTable[] = [];
   /** Once `finish` ends: the sources that `strings` is made of. */
   reaching: readonly ReachingSource[] = [];
   private readonly keyChecks?: KeyCheckInputs;

   constructor({ forBuilds = false }: { forBuilds?: boolean } = {}) {
      if (forBuilds) this.keyChecks = emptyKeyCheckInputs();
   }

   /** Nothing of `file` is kept when this throws. */
   async add(file: PlannedFile): Promise<void> {
      const own: BuildPlanParts = emptyBuildPlanParts();
      const malloyModel = await file.materializer.getModel();
      await this.naming(file.modelPath, () =>
         collectModelBuildPlan(own, {
            ...modelPlanArgs(
               { ...file, malloyModel },
               {},
               { crossFileCompanions: this.crossFileCompanions },
            ),
            withoutAccessReads: true,
            ...(this.keyChecks && { buildSourcesOnly: true }),
         }),
      );
      if (this.keyChecks) {
         addKeyCheckInputs(this.keyChecks, malloyModel, file.materializer);
      }
      mergeBuildPlanParts(this.parts, own);
      this.files.push({
         ...file,
         malloyModel,
         modelDef: modelDefOfModel(malloyModel) as ModelDef,
      });
   }

   /** `plan`, whose failure is told with the file that it failed on. */
   private naming<T>(
      modelPath: string,
      plan: () => T | Promise<T>,
   ): Promise<T> {
      return collectPlanDiagnostics(this.diagnostics, async () => {
         try {
            return await plan();
         } catch (error) {
            reportPlanFailedOnModel(modelPath);
            throw error;
         }
      });
   }

   /** The file at `path` has no model, so its sources are left out. */
   leaveOut(path: string): void {
      this.parts.omittedSources.push(
         ...refusedFileOmissions(compileURL(path).href),
      );
   }

   /** What a run builds from. */
   async buildModels(given: AddressesGiven): Promise<BuildModels> {
      const { facts } = await this.addressing(given, new Map());
      return collectPlanDiagnostics(this.diagnostics, () =>
         buildModelsOf(this.parts, this.keyChecks!, facts),
      );
   }

   /** Only a table's refusal reads them, and to find them walks every model. */
   private async readAccess(): Promise<void> {
      if (Object.keys(this.parts.tables).length === 0) return;
      for (const { modelPath, malloyModel } of this.files) {
         const own = emptyBuildPlanParts();
         await this.naming(modelPath, () => addAccessReads(own, malloyModel));
         mergeBuildPlanParts(this.parts, own);
      }
   }

   /** What the tables' addresses are made of, by `facts` of a plan of these parts. */
   private async addressing(
      given: AddressesGiven,
      connections: Map<string, Connection>,
   ) {
      const { parts } = this;
      const models = modelsOfTables(parts.tables);
      const storedAddress =
         models &&
         (await storedAddressInputsOf(
            {
               ...(await given.addressFilesOf(models)),
               connectionIdentity: (name) => name,
            },
            parts,
            { connections },
         ));
      // A table that lacks its types is left out: the plan refuses what reads it,
      // and that alone. No one reads an extract's address, at a load neither.
      const upstreamSchemas: Record<string, UpstreamSchemaReading> = {};
      for (const table of planUpstreamTables(
         parts,
         storedAddress?.port.keepsUntyped,
      )) {
         const key = upstreamTableKey(table);
         const isExtract =
            namesExtractAddress(table.table) || given.isTarget(table);
         const types: UpstreamSchemaReading | undefined = isExtract
            ? { unread: "not_read" }
            : given.typesOf(table);
         if (types) upstreamSchemas[key] = types;
         this.asked.push({
            ...table,
            ...(isExtract
               ? { ofExtract: true }
               : isUnreadTable(
                    table,
                    types ? { [key]: types } : {},
                    storedAddress?.packageFiles,
                 ) && { untyped: true }),
         });
      }
      const facts = storedAddress
         ? storedTableFactsOf({ ...parts, upstreamSchemas }, storedAddress)
         : {};
      return { storedAddress, upstreamSchemas, facts };
   }

   async finish(
      given: AddressesGiven & {
         dialectOf(connection: string): string;
         materialization:
            | components["schemas"]["PackageMaterializationConfig"]
            | null;
         versionScoped: boolean;
         extractReaderStored: readonly ExtractReaderStoredSource[];
         /** The version declares an extract. */
         holdsExtract: boolean;
      },
   ): Promise<Omit<StoredTables, "strings" | "access">> {
      const { parts, files } = this;
      await this.readAccess();
      const names = [...new Set(parts.builds.map((b) => b.connectionName))];
      const connections = new Map(
         names.map((name) => [
            name,
            {
               name,
               dialectName: given.dialectOf(name),
               getDigest: () => name,
            } as unknown as Connection,
         ]),
      );
      const { storedAddress, upstreamSchemas, facts } = await this.addressing(
         given,
         connections,
      );
      return collectPlanDiagnostics(this.diagnostics, () => {
         const finished = finishBuildPlan(parts, {
            connectionDigests: Object.fromEntries(names.map((n) => [n, n])),
            upstreamSchemas,
            connections,
            versionScoped: given.versionScoped,
            extractReaderStored: given.extractReaderStored,
            ...(storedAddress ? { storedAddress } : {}),
         });
         const {
            connectionDigests,
            connectionTypes: _t,
            proxiedConnections: _p,
            managedConnections: _m,
            addresses: _a,
            compilerKeys,
            missingContainers: _c,
            databaseSourceEligibility: { eligibleEntityIds, refused },
            ...plan
         } = derivePackagePlan(finished, given.materialization);
         const modelDefs = new Map(
            files.map(({ modelPath, modelDef }) => [modelPath, modelDef]),
         );
         const modelDefOf = (path: string) => modelDefs.get(path);
         const declaredSource = (sourceID: string) =>
            declaredSourceIn(files[0]!.packagePath, sourceID, modelDefOf);
         const builtOver = tablesBuildsRead(finished);
         const rollups = Object.entries(plan.tables).flatMap(([id, table]) =>
            table.rollup ? [[id, table.rollup.baseSourceID] as const] : [],
         );
         const readers = readersOf(modelDefs, finished.tables);
         const { names: readBy, ...reads } = readsOf(files, {
            modelDefOf,
            declaredSource,
            bases: plan.sourceBases,
            known: new Set([
               ...Object.keys(finished.tables),
               ...Object.keys(plan.plan?.refusedSources ?? {}),
               ...rollups.flatMap(([, base]) => base ?? []),
               ...readers.flatMap(
                  ({ sourceID, runsOn }) => sourceID ?? runsOn?.sourceID ?? [],
               ),
            ]),
         });
         this.reaching = reachingSources(files, [
            ...readers,
            ...readBy.map(({ reads, ...at }) => ({
               ...at,
               tables: [
                  ...reads.filter((id) => id in finished.tables),
                  ...rollups.flatMap(([id, base]) =>
                     base !== undefined && reads.includes(base) ? id : [],
                  ),
               ],
            })),
         ]);
         const sharedSql = sqlOnTwoConnections(parts.tables);
         return {
            connections: names.sort(),
            plan,
            eligibility: { eligible: [...eligibleEntityIds].sort(), refused },
            tables: Object.fromEntries(
               Object.entries(parts.tables).map(([id, { source }]) => {
                  const authorSql = authorSqlCause(sourceDefOf(source));
                  return [
                     id,
                     {
                        address: facts[id]!,
                        ...(authorSql !== undefined ? { authorSql } : {}),
                        ...(sharedSql.has(id) && {
                           sharedSql: sharedSql.get(id),
                        }),
                        ...(builtOver.has(id) && {
                           builtOver: builtOver.get(id),
                        }),
                        ...containersOfSource(source),
                     },
                  ];
               }),
            ),
            indexes: indexReaches(
               files.flatMap(({ indexed }) => indexed),
               {
                  modelDefOf,
                  connectionDigests,
                  declaredSource,
                  storesNothing: planStoresNothing(
                     true,
                     plan.plan,
                     plan.buildConnectionNames,
                     Object.fromEntries(rollups),
                     given.holdsExtract,
                  ),
                  plan: plan.plan,
                  compilerKeys,
               },
            ),
            indexFreshness: indexFreshnessFactsOf(
               files.map(({ modelPath, sourceInfos }) => [
                  modelPath,
                  {
                     annotationFacts: () =>
                        modelAnnotationFactsOf(
                           sourceInfos,
                           modelDefOf(modelPath) as
                              | { contents?: Record<string, unknown> }
                              | undefined,
                        ),
                  },
               ]),
               plan.plan,
               plan.freshnessFacts,
            ),
            ...reads,
            readers,
            primaryKeys: primaryKeysOf(modelDefs, finished.tables),
            gateGivens:
               given.holdsExtract || Object.keys(finished.tables).length > 0
                  ? sortedOnce([...modelDefs.values()].flatMap(givensOfGates))
                  : [],
            warnings: [
               ...gateJoinFreshnessWarnings(
                  { eligibleEntityIds, refused },
                  plan.plan,
                  plan.materializePlans,
                  [...modelDefs].map(([path, def]) => [
                     path,
                     SourceMap.of(def),
                  ]),
               ),
               ...refuseThroughFilesWarnings(
                  plan,
                  modelDefs,
                  files[0]?.packagePath ?? COMPILE_ROOT,
               ),
            ],
         };
      });
   }
}

const sortedOnce = (names: string[]): string[] => [...new Set(names)].sort();

/** By sourceID, the digest of each table's SQL that a table on another connection has too. */
function sqlOnTwoConnections(
   tables: BuildPlanParts["tables"],
): Map<string, string> {
   const entries = Object.entries(tables);
   const found = new Map<string, string>();
   if (new Set(entries.map(([, t]) => t.source.connectionName)).size < 2) {
      return found;
   }
   const connectionsOf = new Map<string, Set<string>>();
   for (const [id, { source, target }] of entries) {
      let sql: string;
      try {
         sql = sha256Hex(addressSQL(source, target));
      } catch {
         // Malloy has no key for a source with no SQL.
         continue;
      }
      found.set(id, sql);
      connectionsOf.set(
         sql,
         (connectionsOf.get(sql) ?? new Set()).add(source.connectionName),
      );
   }
   return new Map(
      [...found].filter(([, sql]) => connectionsOf.get(sql)!.size > 1),
   );
}

function primaryKeysOf(
   modelDefs: ReadonlyMap<string, ModelDef>,
   tables: FinishedBuildPlan["tables"],
): Record<string, string> {
   if (Object.keys(tables).length === 0) return {};
   const keys = new Map<string, string>();
   for (const { contents } of modelDefs.values()) {
      for (const entry of Object.values(contents)) {
         if (!isSourceDef(entry)) continue;
         const { sourceID, primaryKey } = entry;
         if (sourceID === undefined || primaryKey === undefined) continue;
         if (!keys.has(sourceID)) keys.set(sourceID, primaryKey);
      }
   }
   return Object.fromEntries([...keys].sort(([a], [b]) => (a < b ? -1 : 1)));
}

function readersOf(
   modelDefs: ReadonlyMap<string, ModelDef>,
   tables: FinishedBuildPlan["tables"],
): TableReader[] {
   if (Object.keys(tables).length === 0) return [];
   const rollups = Object.entries(tables).flatMap(([id, { rollup }]) =>
      rollup?.baseSourceID ? [{ base: rollup.baseSourceID, id }] : [],
   );
   const rollupsOf = (source: SourceDef, modelDef: ModelDef) => {
      if (rollups.length === 0) return [];
      const names = [source.sourceID, sourceRenamed(source, modelDef)];
      return rollups.filter(({ base }) => names.includes(base));
   };
   return [...modelDefs].flatMap(([modelPath, modelDef]) => {
      const views = planModelPersistedViews(modelDef).plans;
      const queries = planModelPersistedQueries(modelDef).plans;
      return Object.entries(modelDef.contents).flatMap(([name, entry]) => {
         const sourceID = isSourceDef(entry) ? entry.sourceID : undefined;
         const stored =
            entry.type === "query"
               ? queries.filter((q) => q.queryName === name)
               : [];
         const runsOn = stored.find((q) => q.sourceID !== undefined);
         const ids =
            entry.type === "query"
               ? stored.map((q) => q.buildSourceID)
               : sourceID === undefined
                 ? []
                 : [
                      ...rollupsOf(entry as SourceDef, modelDef).map(
                         ({ id }) => id,
                      ),
                      ...views
                         .filter((v) => v.sourceID === sourceID)
                         .map((v) => v.buildSourceID),
                   ];
         const held = ids.filter((id) => id in tables).sort();
         return held.length === 0
            ? []
            : {
                 modelPath,
                 name,
                 ...(sourceID !== undefined && { sourceID }),
                 ...(runsOn && {
                    runsOn: {
                       sourceID: runsOn.sourceID!,
                       sourceName: runsOn.sourceName!,
                    },
                 }),
                 tables: held,
              };
      });
   });
}

function readsOf(
   files: readonly PlannedFile[],
   {
      modelDefOf,
      declaredSource,
      bases,
      known,
   }: {
      modelDefOf(path: string): ModelDef | undefined;
      declaredSource(
         sourceID: string,
      ): { struct: object; modelDef: ModelDef } | undefined;
      bases: PackagePlan["sourceBases"];
      known: ReadonlySet<string>;
   },
): Pick<StoredTables, "entryPoints" | "reached"> & {
   /** What each name of a file reads, exported or not. */
   names: { modelPath: string; name: string; reads: string[] }[];
} {
   if (known.size === 0) return { entryPoints: [], reached: {}, names: [] };
   const reachOf = (struct: object, modelDef: ModelDef) =>
      reachableSourceIDs(
         isSourceDef(struct as SourceDef)
            ? structsReachedFrom([struct as SourceDef], modelDef)
            : [struct],
         modelDef,
      );
   const declared = new Map<string, ReadonlySet<string>>();
   /** `ids`, what those read, and with `steps` what each is written over. */
   const readFrom = (
      ids: Iterable<string>,
      steps: PackagePlan["sourceBases"] = {},
   ): Set<string> => {
      const reached = new Set(ids);
      // A file does not hold what the imports of its imports are made from, so
      // each source is read again in the file that declares it. The set grows
      // while it is walked, and the walk takes in what is added.
      for (const id of reached) {
         let next = declared.get(id);
         if (!next) {
            const source = declaredSource(id);
            next = source ? reachOf(source.struct, source.modelDef) : new Set();
            declared.set(id, next);
         }
         for (const one of next) reached.add(one);
         if (Object.hasOwn(steps, id)) {
            for (const { base } of steps[id]!) reached.add(base);
         }
      }
      return reached;
   };
   const knownOf = (ids: Iterable<string>) =>
      [...ids].filter((id) => known.has(id)).sort();
   /** By name, what each source and query of the file reads, and what a query runs over. */
   const namesOf = (modelPath: string) => {
      const modelDef = modelDefOf(modelPath)!;
      return new Map(
         Object.entries(modelDef.contents).map(([name, entry]) => {
            const source = sourceRunOver(entry, modelDef);
            const reads = knownOf(
               readFrom([
                  ...reachOf(entry, modelDef),
                  ...(source ? reachOf(source, modelDef) : []),
               ]),
            );
            return [name, { source, reads }] as const;
         }),
      );
   };
   const reached: Record<string, string[]> = {};
   const every: ReturnType<typeof readsOf>["names"] = [];
   const entryPoints = files.flatMap(({ modelPath, exports }) => {
      const modelDef = modelDefOf(modelPath)!;
      const names = namesOf(modelPath);
      const { contents } = modelDef;
      const all = knownOf(
         readFrom(
            [
               ...[...names.values()].flatMap(({ reads }) => reads),
               ...Object.values(contents).flatMap((entry) => [
                  ...sourceIDsReached(entry, contents),
               ]),
            ],
            bases,
         ),
      );
      for (const [name, { reads }] of names) {
         every.push({ modelPath, name, reads });
      }
      if (all.length > 0) reached[modelPath] = all;
      return exports.flatMap((name) => {
         const one = names.get(name);
         if (!one) return [];
         const { source, reads } = one;
         return {
            modelPath,
            name,
            reads,
            // As a query's own entry point is judged.
            gated:
               source !== undefined &&
               collectEntryPointGates(source, modelDef, new Set(), true)
                  .length > 0,
         };
      });
   });
   return { entryPoints, reached, names: every };
}
