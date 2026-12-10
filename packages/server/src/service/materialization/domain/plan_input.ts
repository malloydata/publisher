// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package must expose for its build plan to be compiled: its model
 * paths and root, its Malloy config and connections, and its package-level
 * materialization config.
 *
 * Implemented by `Package` and the materialization service; read by the
 * planner (plan/build_plan.ts) and the host port (host.ts).
 *
 * Types only.
 */

import type { ColumnContract } from "./column_contract";
import type {
   Connection as MalloyConnection,
   MalloyConfig,
} from "@malloydata/malloy";
import type { components } from "../../../api";
import type { UpstreamSchemaReadings, UpstreamTable } from "./upstream_schemas";
import type {
   TargetContainer,
   TargetContainerReadings,
} from "./target_containers";

/**
 * The column contract the package has bound for the table of `sourceID`, or
 * undefined when none is bound (or it records none): what a plan judges an
 * extension table's build over a pair-table parent by (the parent's leaf key
 * checks, `ColumnContract.keys`) before any run.
 */
export type BoundTableContract = (
   sourceID: string,
) => ColumnContract | undefined;

type WirePackageMaterialization =
   components["schemas"]["PackageMaterializationConfig"];

/**
 * Minimal surface a package must expose to compile its build plan; satisfied by
 * {@link Package} and the materialization service.
 */
/**
 * A stored source over an extract's reader (`extract_reader_stored`), as the
 * package's extract scan found it: refused alone in the build plan.
 */
export interface ExtractReaderStoredSource {
   modelPath: string;
   /** The stored source's declared name. */
   sourceName: string;
   /** 0-based line of its definition. */
   line: number;
   message: string;
}

export interface BuildPlanPackage {
   /** The stored sources over extract readers its scan found; none when absent. */
   extractReaderStored?(): Promise<readonly ExtractReaderStoredSource[]>;
   getModelPaths(): string[];
   /**
    * Whether the installed model at `modelPath` failed only because it reads
    * a refused extract's target (`SerializedModel.readsRefusedExtract`): the
    * package serves without it, so its plan leaves it out. Absent: none do.
    */
   readsRefusedExtract?(modelPath: string): boolean;
   getPackagePath(): string;
   getMalloyConfig(): MalloyConfig;
   getMalloyConnection(name: string): Promise<MalloyConnection>;
   /**
    * The package-level `materialization` config (publisher.json), the
    * least-specific layer for per-source resolution.
    */
   getMaterializationConfig(): WirePackageMaterialization | null;
   /**
    * The package's metadata, for its materialization `scope`: under
    * `scope: "version"` every table name takes the version's suffix, which
    * decides which sources share a table.
    */
   getPackageMetadata(): { scope?: string | null };
   /**
    * The published version this package is, if any. Only a published
    * version of a `scope: "version"` package names its tables per version;
    * an unversioned package writes an author's `name=` as given whatever its
    * scope.
    */
   getVersionId(): string | undefined;
   /**
    * Whether this package's plan plans each `publisher` proxy as the host
    * connection it stands for (`CompiledBuildPlan.proxiedConnections`):
    * true under simulated materialization for an unversioned package.
    * Absent (a spec's package): false.
    */
   plansProxiesAsHost?(): boolean;
   /**
    * The native column types of `tables` (the tables its persist sources
    * read), for the plan's addresses to fold in. `load`: as this load reads
    * them (again, under an explicit reload or publish). `run`: as the plan
    * in force read them, so a run addresses each source as its load did.
    * Absent (a spec's package), none is read and every address is its SQL's
    * alone.
    */
   readUpstreamSchemas?(
      tables: UpstreamTable[],
      use: "load" | "run",
   ): Promise<UpstreamSchemaReadings>;
   /**
    * Whether each of `containers` (the datasets and schemas its database
    * tables' `name=` place them in) exists, each read once, so the plan
    * refuses a table whose container does not (`container_not_found`).
    * Absent (a spec's package), none is read and none is refused for it.
    */
   readTargetContainers?(
      containers: TargetContainer[],
   ): Promise<TargetContainerReadings>;
   /**
    * The contract bound for a table, which a plan judges an
    * extension's build over a pair-table parent by. Absent (the load worker,
    * a spec's package): judged at build.
    */
   boundTableContract?: BoundTableContract;
}
