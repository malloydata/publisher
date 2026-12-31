// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run needs of a version's stored tables and the version's file lacks, as
 * plain data: the compiled models that hold the tables' build sources, and the key
 * checks that only a build runs. The load worker makes it from the saved models
 * ({@link buildModelsOf}), and the thread that builds makes each table's build
 * SQL from it ({@link tablesToBuild}), with no text compiled.
 *
 * What is decided of a table (its kind, its address, its gate, that it is refused) is
 * the version's file's alone, and not in here. It is kept nowhere: each run asks anew.
 *
 * The load worker runs this: import nothing that opens a database.
 */

import {
   type Connection,
   type LookupConnection,
   MalloyConfig,
   type ModelDef,
   type ModelMaterializer,
   type PersistSource,
} from "@malloydata/malloy";
import type { StoredTableFacts } from "../../address/stored_facts";
import { createEventLoopYielder } from "../../core/event_loop_yield";
import { deserialize, serialize } from "v8";
import {
   buildSQL,
   buildTargetsOf,
   declaredBuild,
} from "../../governance/build_statement";
import { plannedModelDefOf } from "../../model/ir/compiled_model";
import { makeHydrationRuntime } from "../../model/model_runtime";
import { BuildCancelledError } from "../domain/build_cancelled";
import type { BuildFile } from "../domain/build_file";
import type { CompiledBuildPlan } from "../domain/compiled_build_plan";
import {
   type KeyCheckCompiler,
   keyCheckCompilerKey,
} from "../domain/key_check";
import type { TablePlanData } from "../domain/package_plan";
import type {
   OverStoredBase,
   RollupVariantPlan,
   TablePlan,
} from "../domain/table_plans";
import {
   compiledSourceIDOf,
   plannedSources,
   presentAs,
   type Untextable,
} from "./addressing";
import { type BuildPlanParts, plannedFacts } from "./build_plan";
import { compileRunKeyChecks, type KeyCheckInputs } from "./run_key_checks";

/** What a stored table's address is made of, or why it has none. */
type TableAddress = StoredTableFacts | Untextable;

/** A build source: which of the models holds it, and under which sourceID. */
interface SourceAt {
   model: number;
   sourceID: string;
   /** The author's source that it stands for ({@link presentAs}). */
   as?: { name: string; sourceID: string };
}

/** {@link OverStoredBase}, with each source of it told as an `S`. */
type OverStored<S> = Pick<
   OverStoredBase,
   "rerootedSourceID" | "upstreamSourceIDs" | "pairLeafKeys"
> & {
   source: S;
   baseBuildSource?: S;
   plannedBaseSource?: S;
   alsoOver?: readonly {
      baseBuildSource: S;
      rerootedSourceID: string;
      plannedSource?: S;
   }[];
};

/** `over`, with each source of it as `to` tells it. */
function eachSource<A, B>(
   {
      source,
      baseBuildSource,
      plannedBaseSource,
      alsoOver,
      ...data
   }: OverStored<A>,
   to: (source: A) => B,
): OverStored<B> {
   return {
      ...data,
      source: to(source),
      ...(baseBuildSource && { baseBuildSource: to(baseBuildSource) }),
      ...(plannedBaseSource && { plannedBaseSource: to(plannedBaseSource) }),
      ...(alsoOver && {
         alsoOver: alsoOver.map(
            ({ baseBuildSource, plannedSource, ...one }) => ({
               ...one,
               baseBuildSource: to(baseBuildSource),
               ...(plannedSource && { plannedSource: to(plannedSource) }),
            }),
         ),
      }),
   };
}

/** What only a run's plan has of a rollup. */
const RUN_KEY_CHECKS = [
   "keyCheck",
   "parentKeyChecks",
   "grainJoinKeyChecks",
] as const satisfies (keyof RollupVariantPlan)[];
type RunKeyChecks = Pick<RollupVariantPlan, (typeof RUN_KEY_CHECKS)[number]>;

/** Plain data: it crosses from the worker as it is. */
export interface BuildModels {
   models: Uint8Array[];
   /** By sourceID: each stored table that the models declare, also one the plan refuses. */
   tables: Record<
      string,
      {
         source: SourceAt;
         /** What its address is made of, by which it is known to be the planned one. */
         address: TableAddress;
         /** Of a rollup. */
         keyChecks?: RunKeyChecks;
         overStored?: OverStored<SourceAt>;
      }
   >;
   addressReads: NonNullable<CompiledBuildPlan["addressReads"]>;
   /** By path, also of one with no model. Absent: not known. */
   files?: Record<string, BuildFile>;
}

/** The build models of `parts`, all of a version's files, with the run's key checks. `addresses`: of each table. */
export async function buildModelsOf(
   { tables, addressReads }: Pick<BuildPlanParts, "tables" | "addressReads">,
   keyChecks: KeyCheckInputs,
   addresses: Readonly<Record<string, TableAddress>>,
): Promise<BuildModels> {
   // The plan of the version's file may hold the same rollups, with no such check.
   const own = Object.fromEntries(
      Object.entries(tables).map(([id, table]) => [
         id,
         table.rollup ? { ...table, rollup: { ...table.rollup } } : table,
      ]),
   ) as BuildPlanParts["tables"];
   await compileRunKeyChecks({ tables: own }, keyChecks);
   return modelsOf({ tables: own, addressReads }, addresses);
}

function modelsOf(
   { tables, addressReads }: Pick<BuildPlanParts, "tables" | "addressReads">,
   addresses: Parameters<typeof buildModelsOf>[2],
): BuildModels {
   const models = new Map<ModelDef, number>();
   const at = (source: PersistSource): SourceAt => {
      const model = plannedModelDefOf(source) as ModelDef;
      if (!models.has(model)) models.set(model, models.size);
      const compiledID = compiledSourceIDOf(source);
      const { name, sourceID } = source;
      return {
         model: models.get(model)!,
         sourceID: compiledID ?? sourceID,
         ...(compiledID !== undefined && { as: { name, sourceID } }),
      };
   };
   const held: BuildModels["tables"] = {};
   for (const [sourceID, table] of Object.entries(tables)) {
      const { source, rollup } = table;
      const { overStoredBase } = table as { overStoredBase?: OverStoredBase };
      held[sourceID] = {
         source: at(source),
         address: addresses[sourceID]!,
         ...(rollup && {
            keyChecks: runKeyChecksOf(rollup as RollupVariantPlan),
         }),
         ...(overStoredBase && { overStored: eachSource(overStoredBase, at) }),
      };
   }
   // Each on its own, so that the main thread reads one at a time.
   const bytes = [...models.keys()].map((model) => serialize(model));
   return { models: bytes, tables: held, addressReads };
}

const runKeyChecksOf = (rollup: RollupVariantPlan): RunKeyChecks =>
   Object.fromEntries(
      RUN_KEY_CHECKS.flatMap((key) =>
         rollup[key] === undefined ? [] : [[key, rollup[key]]],
      ),
   );

/**
 * Each of `planned`, the tables that the version's file and the settings of this
 * moment leave to build, with the source that builds it, and the compiler of each of
 * its uniqueness checks. Throws for one that `built` does not hold: no table is built
 * from anything else.
 */
export async function tablesToBuild(
   planned: Readonly<Record<string, TablePlanData>>,
   built: BuildModels,
   /** The connections that the build runs on: Malloy's keys are of their digests. */
   connections: LookupConnection<Connection>,
   signal?: AbortSignal,
): Promise<{
   tables: Record<string, TablePlan>;
   keyCheckCompilers: Map<string, KeyCheckCompiler>;
}> {
   const heldOf = (sourceID: string) => {
      const held = built.tables[sourceID];
      if (!held) throw new Error(`No build model is made of ${sourceID}.`);
      return held;
   };
   const wanted = new Set<number>();
   for (const sourceID of Object.keys(planned)) {
      const { source, overStored } = heldOf(sourceID);
      wanted.add(source.model);
      if (overStored) eachSource(overStored, ({ model }) => wanted.add(model));
   }
   const opened = await openModels(built, wanted, connections, signal);
   const sourceOf = ({ model, sourceID, as }: SourceAt) => {
      const source = opened.get(model)!.sources.get(sourceID);
      if (!source) throw new Error(`No build source is made of ${sourceID}.`);
      return as ? presentAs(source, as) : source;
   };
   const tables: Record<string, TablePlan> = {};
   const keyCheckCompilers = new Map<string, KeyCheckCompiler>();
   for (const [sourceID, table] of Object.entries(planned)) {
      const held = heldOf(sourceID);
      const {
         name: _name,
         connectionName: _connection,
         overStoredBaseCandidate,
         rollup,
         ...data
      } = table as TablePlanData & { overStoredBaseCandidate?: true };
      if (Boolean(overStoredBaseCandidate) !== Boolean(held.overStored)) {
         throw new Error(`The build of ${sourceID} is not the planned one.`);
      }
      tables[sourceID] = {
         ...data,
         ...(rollup && { rollup: withKeyChecks(rollup, held.keyChecks) }),
         ...plannedFacts(sourceOf(held.source), data.modelPath!),
         ...(held.overStored && {
            overStoredBase: eachSource(held.overStored, sourceOf),
         }),
      } as TablePlan;
      const { materializer } = opened.get(held.source.model)!;
      for (const { queryName } of data.materialize?.uniquenessChecks ?? []) {
         keyCheckCompilers.set(
            keyCheckCompilerKey(sourceID, queryName),
            (buildManifest, connectionDigests) =>
               buildSQL(
                  declaredBuild(materializer.loadQueryByName(queryName)),
                  { buildManifest, connectionDigests },
               ),
         );
      }
   }
   return { tables, keyCheckCompilers };
}

/** The models of `built` at `wanted`, each with its build sources, one after another. */
async function openModels(
   built: BuildModels,
   wanted: ReadonlySet<number>,
   connections: LookupConnection<Connection>,
   signal?: AbortSignal,
) {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => connections);
   // Of no package: the models are compiled already, so no file is read.
   const runtime = makeHydrationRuntime("", config);
   const yielder = createEventLoopYielder();
   const opened = new Map<
      number,
      { materializer: ModelMaterializer; sources: Map<string, PersistSource> }
   >();
   for (const index of wanted) {
      const bytes = built.models[index];
      if (!bytes) throw new Error("A run's build model is missing.");
      // SQL is generated for each source of a model at once.
      await yielder.maybeYield();
      if (signal?.aborted) throw new BuildCancelledError();
      const materializer = runtime._loadModelFromModelDef(
         deserialize(bytes) as ModelDef,
      );
      const model = await materializer.getModel();
      const sources = plannedSources(await buildTargetsOf(runtime, model));
      opened.set(index, {
         materializer,
         sources: new Map(sources.map((one) => [one.sourceID, one])),
      });
   }
   return opened;
}

function withKeyChecks<T extends object>(
   rollup: T,
   checks: RunKeyChecks | undefined,
): T {
   const plan: T & RunKeyChecks = { ...rollup };
   for (const key of RUN_KEY_CHECKS) delete plan[key];
   return Object.assign(plan, checks);
}
