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
 * Types only, but {@link modelsOfTables}, which says whether a plan asks for
 * its {@link StoredAddressPort} at all.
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
 * A definition's text as a stored table's text address hashes it
 * (service/address/stored_address.ts `StoredText`), as the package's scan
 * read it.
 */
export interface StoredTextData {
   kind: "source" | "query" | "view";
   body: string;
   ancestors: readonly (readonly [string, string])[];
   aliases: readonly string[];
   givens: readonly string[];
   flags: readonly string[];
   /** Which definition each name read stands for, when the texts alone do not say. */
   links?: readonly unknown[];
   /** Each source or given its text reads that names no declaration the scan found. */
   unresolved?: readonly string[];
}

/** A package file a stored source reads, as the text address hashes it: by content in a published version, else by path. */
export type PackageFileData =
   | { path: string; size: number; sha256: string }
   | { path: string; refused: true }
   | { path: string; versionId: string }
   | { path: string };

/** Definitions' texts, each computed when it is asked for. */
export type StoredTexts = Pick<
   ReadonlyMap<string, StoredTextData>,
   "get" | "keys"
>;

/**
 * The models that declare `tables`, whose text addresses the plan computes;
 * undefined when the plan stores nothing. Only a planned table's address
 * reads the port, so a plan with none is finished without asking for it.
 */
export function modelsOfTables(
   tables: Readonly<Record<string, { modelPath?: string }>>,
): string[] | undefined {
   const planned = Object.values(tables);
   if (planned.length === 0) return undefined;
   return [...new Set(planned.flatMap((t) => t.modelPath ?? []))];
}

/**
 * What a stored table's text address reads of its package, beside the plan:
 * computed, not used yet (service/address/stored_address.ts).
 */
export interface StoredAddressPort {
   environmentName: string;
   packageName: string;
   /** Each definition's text, by `storedTextKey(modelPath, name)`. */
   texts: StoredTexts;
   /**
    * Connection `name`'s `storedIdentity/1`, read from `connection` as built:
    * the digest it falls back to the driver's, never the fingerprint.
    */
   connectionIdentity(name: string, connection: MalloyConnection): string;
   /**
    * The package files `handle`, a table a source reads on connection
    * `connectionName`, covers (a path, a glob, a directory or a list), each
    * as the text address hashes it; none when it names no file of the
    * package.
    */
   packageFiles(
      connectionName: string,
      handle: string,
   ): Promise<readonly PackageFileData[]>;
   /**
    * The package's sandbox: the connection that reads the package's files
    * by a relative path. A read on it that is not a table read (`.sql()`, a
    * `%{}` embed) may name any of them in its SQL, so it folds
    * {@link manifestFiles}, or {@link foldVersionId}.
    */
   packageConnection?: string;
   /**
    * Every file of a published version's manifest, each as the text address
    * hashes it; absent outside a published version, and where
    * {@link foldVersionId} stands for the files.
    */
   manifestFiles?: readonly PackageFileData[];
   /**
    * A table over a column whose type no database gives
    * (inputs/untyped_reads.ts) has an address all the same: a version published
    * before 0.31.0, until it is published again (`keepsUntyped`).
    */
   keepsUntyped?: true;
   /**
    * A published version whose files exceed the caps, or were published
    * before their hashes were kept: its id, folded in place of the hashes
    * by every source that reads a package file.
    */
   foldVersionId?: string;
}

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
    * The model files a published version refused because they did not
    * compile: each answers 409, so the plan leaves its sources out
    * (`model_refused`) and never compiles it. Absent: none.
    */
   refusedModelPaths?(): ReadonlySet<string>;
   getPackagePath(): string;
   getMalloyConfig(): MalloyConfig;
   /**
    * The connections its plan compiles against: {@link getMalloyConfig}'s,
    * with each schema a published version's input contract holds answered
    * from it. For compiles only. Absent (a spec's package): the package's.
    */
   getCompileConfig?(): MalloyConfig;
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
    * refuses a table whose container does not (`container_not_found`). A
    * published version's plan only warns of it, when it is published.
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
   /**
    * What its stored tables' text addresses read of it, for a build's plan
    * to compute them beside today's addresses. Absent (the load worker, a
    * spec's package): none is computed.
    */
   storedAddressPort?(
      /** The models that declare them ({@link modelsOfTables}), read ahead. */
      models?: readonly string[],
   ): Promise<StoredAddressPort | undefined>;
}
