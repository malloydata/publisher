// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How the rest of the server reaches a package and its models:
 * {@link packageFromFolder} loads one from its folder,
 * {@link packageToAnswer} gives the one a request reads, and
 * {@link withModel} one of its models ({@link withModels}, several).
 * `service/materialization/` asks its host for a package instead (host.ts).
 */

import type { PackageName, VersionRef } from "../core/identity";
import type { Model } from "./model";
import { Package } from "./package";

type CreateArguments = Parameters<typeof Package.create>;

interface PackageFromFolder extends NonNullable<CreateArguments[5]> {
   environmentName: string;
   packageName: string;
   packagePath: string;
   /** The connections the package's models read through. */
   connections: CreateArguments[3];
   /**
    * Delete `packagePath` if the load fails: only for a caller that made the
    * directory (see {@link Package.create}).
    */
   cleanupOnFailure?: boolean;
}

/** Load the package at `packagePath`: compiled, and ready to answer. */
export function packageFromFolder({
   environmentName,
   packageName,
   packagePath,
   connections,
   cleanupOnFailure = false,
   ...options
}: PackageFromFolder): Promise<Package> {
   return Package.create(
      environmentName,
      packageName,
      packagePath,
      connections,
      cleanupOnFailure,
      options,
   );
}

interface ServesPackages {
   getPackage(
      packageName: PackageName,
      reload: false,
      options?: { versionId?: VersionRef },
   ): Promise<Package>;
}

/**
 * The package that answers a request: the version named, or `latest`. A
 * request asks once and passes the package on, since a second call may give
 * another version.
 */
export function packageToAnswer(
   environment: ServesPackages,
   packageName: PackageName,
   version?: { versionId?: VersionRef },
): Promise<Package> {
   return environment.getPackage(packageName, false, version);
}

type ReadsModels = Pick<Package, "getModel" | "modelsInUse">;

/**
 * What `run` makes of the model at `modelPath`, undefined when the package
 * has no such file. The model is read only inside `run`: what is needed of it
 * later, `run` returns.
 */
export async function withModel<R>(
   pkg: ReadsModels,
   modelPath: string,
   run: (model: Model | undefined) => R | Promise<R>,
): Promise<R> {
   return pkg.modelsInUse
      ? pkg.modelsInUse.useOne(modelPath, run)
      : withModels(pkg, [modelPath], ([model]) => run(model));
}

/**
 * {@link withModel} for several files whose models are read against each
 * other. They are all of one load of the package, never some from before a
 * reload and some from after, and all in memory until `run` ends, with those of
 * every file that they import.
 */
export async function withModels<R>(
   pkg: ReadsModels,
   modelPaths: readonly string[],
   run: (models: (Model | undefined)[]) => R | Promise<R>,
): Promise<R> {
   return pkg.modelsInUse
      ? pkg.modelsInUse.use(modelPaths, run)
      : run(modelPaths.map((modelPath) => pkg.getModel(modelPath)));
}

/**
 * {@link withModels} for what the models say of themselves. It reads none of the
 * files that they import, so `run` asks no query.
 */
export async function withModelsAlone<R>(
   pkg: ReadsModels,
   modelPaths: readonly string[],
   run: (models: (Model | undefined)[]) => R | Promise<R>,
): Promise<R> {
   return pkg.modelsInUse
      ? pkg.modelsInUse.useAlone(modelPaths, run)
      : withModels(pkg, modelPaths, run);
}
