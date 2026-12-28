// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a version's folder says of the work to make its saves, before anything compiles. */

import * as path from "path";
import { pathToFileURL } from "url";
import { MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX } from "../../constants";
import { listPackageTree, readPackageURL } from "../../utils";
import type { VersionToMake } from "../compile/saves/version_maker";
import {
   materializationWithQueryMetadata,
   type PackageScope,
   parsePackageMaterialization,
   queryBoundaryActive,
   readPackageManifest,
   resolveExplores,
   resolvePackageQueryMetadata,
   resolvePackageScope,
} from "../core/package_manifest";
import { importedIn, mayDeclareExtract } from "../extracts/extract_scan";
import { PackageManifestError } from "../../errors";

interface VersionFolder {
   /** Its model files, notebooks included, by their paths in the package. */
   paths: string[];
   /** Whether the package limits what can be queried. */
   queriesLimited: boolean;
   /**
    * Whether a file declares an extract, or may, so that its extracts are to be
    * scanned.
    */
   declaresExtract: boolean;
   /** What its `publisher.json` says of its stored tables. */
   materialization: NonNullable<
      VersionToMake["job"]["storedTables"]
   >["materialization"];
   scope: PackageScope;
}

export async function versionFolder(folder: string): Promise<VersionFolder> {
   const paths = (await listPackageTree(folder))
      .map((file) => path.relative(folder, file).replace(/\\/g, "/"))
      .filter(
         (file) =>
            file.endsWith(MODEL_FILE_SUFFIX) ||
            file.endsWith(NOTEBOOK_FILE_SUFFIX),
      )
      // By code point: a locale's order varies by server.
      .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
   const read = await readPackageManifest(folder);
   if (!("manifest" in read)) throw new PackageManifestError(read.message);
   const {
      explores: declaredExplores,
      queryableSources,
      materialization,
      queryMetadata,
      scope,
   } = read.manifest;
   const { explores } = resolveExplores({
      declaredExplores,
      declaredQueryableSources: queryableSources,
      modelPaths: paths,
   });
   return {
      paths,
      queriesLimited: queryBoundaryActive({
         explores,
         queryableSources: queryableSources === "all" ? "all" : "declared",
      }),
      declaresExtract: await anyDeclaresExtract(folder, paths),
      materialization: materializationWithQueryMetadata(
         parsePackageMaterialization(materialization),
         resolvePackageQueryMetadata(queryMetadata, materialization)
            .queryMetadata,
      ),
      scope: resolvePackageScope(scope, materialization).scope,
   };
}

async function anyDeclaresExtract(
   folder: string,
   paths: readonly string[],
): Promise<boolean> {
   for (const file of paths) {
      const text = await readPackageURL(
         folder,
         pathToFileURL(path.join(folder, file)),
      ).catch(() => ""); // It is missing or leads out: the job says so of the file.
      if (mayDeclareExtract(text)) return true;
      // An import reads a file of any name: the scan follows it, and so says.
      const isListed = (named: string) =>
         paths.includes(path.posix.join(path.posix.dirname(file), named));
      if (!importedIn(text)?.every(isListed)) return true;
   }
   return false;
}
