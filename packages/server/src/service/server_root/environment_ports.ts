// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The narrow roles the EnvironmentStore plays for its consumers. A controller,
 * MCP tool, use case or retrieval function takes the smallest of these it
 * uses, so it (and its spec's fake) names exactly what it reads from the
 * store. EnvironmentStore implements them all; nothing else does in
 * production.
 */

import type { PackageFetched } from "../package_sources";
import type { components } from "../../api";
import type { CatalogDriver } from "../../storage/catalog_driver";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import type { DerivedStore } from "../../storage/derived_store";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   Environment,
   PackageListingOptions,
} from "../environment/environment";
import type { EnvironmentName } from "../core/identity";

type ApiEnvironment = components["schemas"]["Environment"];
type ApiServerStatus = components["schemas"]["ServerStatus"];
type ApiPackageMaterializationSchedule =
   components["schemas"]["PackageMaterializationSchedule"];
type ApiMaterializationSchedulerStatus =
   components["schemas"]["MaterializationSchedulerStatus"];

/**
 * The standalone materialization scheduler, as a package's resource reads
 * it. Attached to the store only while a scheduler runs.
 */
export interface MaterializationScheduleReader {
   /**
    * Where it holds one package's or version's schedule; `cron` is the one
    * the package declares.
    */
   scheduleStatus(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      cron: string,
   ): ApiPackageMaterializationSchedule;
   /**
    * What its last sweep recorded for one package's or version's schedule;
    * undefined when no sweep has reached it.
    */
   recordedSchedule(
      target: {
         environmentName: string;
         packageName: string;
         versionId?: string;
      },
      cron: string,
   ): ApiPackageMaterializationSchedule | undefined;
   /** Its bounds and its schedules by state, for `/status`. */
   schedulerStatus(): ApiMaterializationSchedulerStatus;
}

/**
 * The body of `GET /status` and `get_status`: the API schema, with the fields
 * the store always sets required.
 */
export type ServerStatusBody = ApiServerStatus &
   Required<
      Pick<
         ApiServerStatus,
         | "timestamp"
         | "environments"
         | "initialized"
         | "frozenConfig"
         | "operationalState"
         | "version"
      >
   >;

/** What `getStatus` may include beyond the default. */
export interface StatusOptions {
   /** Report packages still loading, as well as those loaded. */
   includeLoading?: boolean;
}

/**
 * Resolve an environment by name, and through it its packages and models.
 * Waits for the store's initialization; throws EnvironmentNotFoundError for
 * an environment that does not exist.
 */
export interface PackageLookup {
   getEnvironment(
      environmentName: EnvironmentName,
      reload?: boolean,
   ): Promise<Environment>;
}

/** The environment held in memory under a name, without loading it. */
export interface EnvironmentPeek {
   peekEnvironment(name: string): Environment | undefined;
}

/** The environments loaded in memory now; never loads one. */
export interface LoadedEnvironmentsReader {
   getLoadedEnvironments(): Environment[];
}

/** Every environment, serialized for an API response, plus lookup by name. */
export interface EnvironmentCatalog extends PackageLookup {
   listEnvironments(
      skipInitializationCheck?: boolean,
      options?: PackageListingOptions,
   ): Promise<ApiEnvironment[]>;
}

/** Whether `frozenConfig` forbids runtime changes to environments and packages. */
export interface ConfigFreezeReader {
   readonly publisherConfigIsFrozen: boolean;
}

/** Whether MCP offers hidden files and sources (`mcp.includeHiddenFilesAndSources`). */
export interface McpExposureReader {
   readonly mcpIncludeHiddenFilesAndSources: boolean;
}

/** The body of `GET /status` and `get_status`. */
export interface StatusReader {
   getStatus(options?: StatusOptions): Promise<ServerStatusBody>;
}

/** Environment CRUD, for the environment routes. */
export interface EnvironmentAdmin extends EnvironmentCatalog {
   addEnvironment(environment: ApiEnvironment): Promise<Environment>;
   updateEnvironment(
      environmentName: string,
      payload: ApiEnvironment,
   ): Promise<Environment>;
   deleteEnvironment(environmentName: string): Promise<Environment | undefined>;
   /** The environment as the routes answer it, with its syncs in their public view. */
   serializeEnvironment(environment: Environment): Promise<ApiEnvironment>;
}

/** Package publish and delete, for the package routes. */
export interface PackageAdmin extends PackageLookup, ConfigFreezeReader {
   /** The running scheduler; undefined when none runs. */
   materializationScheduler?(): MaterializationScheduleReader | undefined;
   /** Returns the ids of the versions it deleted (see deletePackage). */
   deletePackageFromDatabase(
      environmentName: string,
      packageName: string,
   ): Promise<string[]>;
   downloadPackageInto(
      environmentName: string,
      packageName: string,
      packageLocation: string,
      targetPath: string,
   ): Promise<PackageFetched>;
}

/**
 * Connection create, update and delete, for ConnectionService: the
 * environment's connection rows are written through the metadata repository
 * and the environment's live Malloy config is rebuilt to match.
 */
export interface ConnectionAdmin extends PackageLookup, ConfigFreezeReader {
   readonly finishedInitialization: Promise<void>;
   readonly storageManager: {
      getRepository(): ResourceRepository;
      /** How the catalog reports a duplicate key. */
      getCatalogDriver(): Pick<CatalogDriver, "isUniqueViolation">;
   };
}

/**
 * The server's own DuckDB databases (the search index's rows, the theme),
 * handed to the code that reads and writes it instead of that code reaching
 * through the store. Throws until storage has initialized.
 */
export interface CatalogDatabase {
   getDuckDbConnection(): DuckDBConnection;
   /** What retrieval made from the models and the databases (derived_store.ts). */
   getDerivedStore(): DerivedStore;
}
