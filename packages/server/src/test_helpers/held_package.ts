// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A package of a version that the server holds, whose models are read from its saves. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { ModelsInMemory } from "../service/compile/saves/models_in_memory";
import { SaveStore } from "../service/compile/saves/save_store";
import { VersionFiles } from "../service/compile/saves/version_file";
import { VersionRecord } from "../service/compile/saves/version_record";
import { listingJob, toList } from "../service/compile/saves/version_to_list";
import { toServe } from "../service/compile/saves/version_to_serve";
import { writeVersionFile } from "../service/compile/saves/whole_saves";
import { ModelCache } from "../service/model/model_cache";
import { Package } from "../service/package/package";
import type { VersionToServe } from "../service/package/version_to_serve";
import { wholeSavesOf } from "./models_from_saves";

type OfVersion = Parameters<typeof Package.ofVersion>[0];

interface HowHeld extends Partial<Omit<OfVersion, "version">> {
   /** Stands between the version and the package. */
   through?(version: VersionToServe): VersionToServe;
}

/** The package in `folder` of the version `record`, whose saves are in `directory`. */
export async function heldPackage(
   folder: string,
   directory: string,
   record: VersionRecord,
   maxBytes: number,
   { through = (version) => version, ...more }: HowHeld = {},
) {
   const cache = new ModelCache({ maxBytes });
   const pkg = await Package.ofVersion({
      environmentName: "env",
      packageName: path.basename(folder),
      folder,
      ...more,
      connections: () => new MalloyConfig({ connections: {} }),
      version: through(
         toServe(
            record,
            new ModelsInMemory(new SaveStore(directory), cache),
            () => async () => {
               throw new Error("Its saves are whole.");
            },
         ),
      ),
   });
   return { pkg, cache, record };
}

/** The version of the package in `folder`, and beside it the folder of its saves. */
export async function savedPackage(folder: string) {
   const directory = fs.mkdtempSync(`${folder}-saves-`);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
   const saves = await wholeSavesOf(folder, directory, duckdb);
   await duckdb.close();
   const { listing } = await Package.listVersion(
      toList(
         listingJob({
            environmentName: "env",
            packageName: path.basename(folder),
            folder,
            directory,
            saves,
         }),
      ),
   );
   const versions = new VersionFiles(directory);
   const { key } = (await writeVersionFile(versions, {
      ...saves,
      contentHash: "content",
      listing,
   }))!;
   const file = await versions.get(key);
   if (!file.found) throw new Error(file.reason);
   const record = new VersionRecord();
   record.compile({ key, version: file.version });
   return { directory, record };
}
