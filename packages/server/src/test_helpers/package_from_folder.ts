// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package loaded from its folder as a server loads one: by an environment of its own
 * that serves the folder where it is, from saves that the load worker makes.
 */

import * as fs from "fs";
import * as path from "path";
import { parsePackageName } from "../service/core/identity";
import { Environment } from "../service/environment/environment";
import {
   type ModelConnectionInput,
   toMalloyConfig,
} from "../service/model/model_runtime";
import {
   decodeContract,
   type VersionContract,
} from "../service/inputs/contract";
import type { components } from "../api";
import type { Package } from "../service/package/package";
import type { Version } from "../storage/DatabaseInterface";
import { folderForRun } from "./folders_for_run";
import { checkInputs, holderForSpecs } from "./holder_for_specs";
import { heldModel } from "./spec_environment";
import { listPackageTree } from "../utils";

type ApiConnection = components["schemas"]["Connection"];

interface PackageFromFolder {
   environmentName: string;
   packageName: string;
   packagePath: string;
   /** The connections the package's models read through. */
   connections: ModelConnectionInput;
   /** The environment's settings. Absent: the connections that the models name, and no destination. */
   configured?: { connections: ApiConnection[]; destinations: ApiConnection[] };
   /** Absent: the package has no version, and is held to no contract. */
   versionId?: string;
   /** The contract that the version has. Absent: its load captures one. */
   contract?: VersionContract;
   /** Its inputs are not checked before it is answered. */
   isUnchecked?: true;
}

/** {@link servedFromFolder}'s package. */
export const packageFromFolder = async (from: PackageFromFolder) =>
   (await servedFromFolder(from)).pkg;

/** The package in its folder, and what makes the one that a reload answers with. */
export async function servedFromFolder({
   environmentName,
   packageName,
   packagePath,
   connections,
   configured,
   versionId,
   contract,
   isUnchecked,
}: PackageFromFolder): Promise<{
   pkg: Package;
   reload: () => Promise<Package>;
}> {
   const folder = folderForRun("package-from-");
   // The load says it, when the folder is not there.
   const files = await modelFilesIn(packagePath).catch(() => []);
   const malloyConfig = toMalloyConfig(connections);
   const named =
      configured?.connections ??
      (await connectionsNamedIn(packagePath, files, malloyConfig));
   const environment = new Environment(
      environmentName,
      folder,
      {
         malloyConfig,
         // A type of no connection, as `standardsql` is, tells no dialect: its opening does.
         dialectNow: (name: string) =>
            configured
               ? undefined
               : named.find((connection) => connection.name === name)?.type,
         releaseConnections: async () => {},
      } as never,
      named,
      configured?.destinations,
   );
   if (versionId !== undefined) {
      // As the store names it: the checks find its connections by that.
      Object.assign(environment, { boundEnvironmentId: "env-1" });
      const row = rowOf(packageName, versionId);
      const pkg = await heldVersion(environment, {
         row,
         folder: packagePath,
         // A store or a host's file is decoded at each read.
         contract: contract && decodeContract(structuredClone(contract)),
      });
      if (!isUnchecked) await pkg.checkInputs();
      // A published version is what it is: a reload answers it unchanged.
      return {
         pkg: await withModelsInMemory(pkg, files),
         reload: async () => pkg,
      };
   }
   await environment.setLiveRoot(packageName, packagePath).catch(() => {});
   const pkg = await environment.addPackage(packageName);
   if (!pkg) throw new Error(`Package ${packageName} did not load.`);
   return {
      pkg: await withModelsInMemory(pkg, files),
      reload: async () =>
         withModelsInMemory(
            await environment.getPackage(parsePackageName(packageName), true),
            await modelFilesIn(packagePath),
         ),
   };
}

/** The model files of the package in `folder`, by their path in it. */
const modelFilesIn = async (folder: string) =>
   (await listPackageTree(folder))
      .map((file) => path.relative(folder, file).split(path.sep).join("/"))
      .filter((file) => /\.(malloy|malloynb)$/.test(file));

const rowOf = (packageName: string, versionId: string) =>
   ({
      environmentId: "env-1",
      packageName,
      versionId,
      status: "ready",
      contentHash: "c",
      manifestPath: null,
      fileManifest: null,
      hostOwned: false,
   }) as unknown as Version;

/** The package of `row`, whose files are in `folder`, as a server that holds it answers. */
async function heldVersion(
   environment: Environment,
   {
      row,
      folder,
      contract,
   }: { row: Version; folder: string; contract?: VersionContract },
): Promise<Package> {
   const { atStart } = environment;
   environment.atStart = () => ({
      ...atStart.call(environment),
      versions: async () => [row],
      contractOf: async () =>
         contract
            ? { state: "held", contract, skipped: [] }
            : { state: "none" },
      contracts: undefined,
      folderOf: async () => folder,
      folderPath: () => folder,
      isHostOwned: () => row.hostOwned,
      manifestTables: async () => undefined,
      runTables: async () => ({ from: "runs", tables: {}, extracts: {} }),
   });
   await checkInputs(environment);
   const holder = holderForSpecs(environment);
   environment.setVersionHolder(holder);
   const prepared = await holder.prepare(
      environment.getEnvironmentName(),
      row,
      {
         ...(!contract && { publish: { folder, accepted: true } }),
         signal: new AbortController().signal,
      },
   );
   await prepared.hold(row);
   const pkg = await (
      environment as unknown as {
         packageOf(held: unknown, folder: string): Promise<Package>;
      }
   ).packageOf(prepared.held, folder);
   // As a publish does.
   if (!contract) await pkg.warnOfMissingContainers();
   return pkg;
}

/** The connections that the models read, as an environment's settings list them, each with its dialect for a type. */
async function connectionsNamedIn(
   packagePath: string,
   files: readonly string[],
   { connections }: ReturnType<typeof toMalloyConfig>,
): Promise<ApiConnection[]> {
   const names = new Set(
      files.flatMap((file) =>
         [
            ...fs
               .readFileSync(path.join(packagePath, file), "utf8")
               .matchAll(/([A-Za-z_]\w*)\s*\.\s*(?:table|sql|virtual)\s*\(/g),
         ].map(([, name]) => name!),
      ),
   );
   names.delete("duckdb");
   const found: object[] = [];
   for (const name of names) {
      const connection = await connections
         .lookupConnection(name)
         .catch(() => undefined);
      if (connection) found.push({ name, type: connection.dialectName });
   }
   return found as ApiConnection[];
}

/** `pkg`, whose models are all in memory, so that a spec reads one with no load. */
async function withModelsInMemory(
   pkg: Package,
   files: readonly string[],
): Promise<Package> {
   const models = new Map(
      await Promise.all(
         files.map(async (file) => [file, await heldModel(pkg, file)] as const),
      ),
   );
   pkg.getModel = (modelPath) => models.get(modelPath);
   return pkg;
}
