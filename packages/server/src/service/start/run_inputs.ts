// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run, or a simulated build, of a held version is planned from (docs/design/storage-hierarchy.md, §8,
 * "The build plan"): the facts of its version file, the settings of this moment, as a
 * bind reads them, and the build models, which the load worker makes for this run.
 * They are kept nowhere. Where the worker cannot make them the run fails: nothing
 * else makes them.
 */

import { BadRequestError, PackageLoadTimeoutError } from "../../errors";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import type { VersionMaker } from "../compile/saves/version_maker";
import type { VersionFile } from "../compile/saves/version_file";
import { NotMadeError } from "../compile/saves/kept_versions";
import type { BuildPlanInputs, FileLeftOut } from "../materialization";
import { BuildCancelledError } from "../materialization/domain/build_cancelled";
import { RunNotPlannedError } from "../materialization/domain/run_not_planned";
import { PackageLoadWorkerExitedError } from "../package/load/package_load_pool";
import { Away } from "./away";
import { connectionsNow } from "./bind_at_start";
import type { VersionAtStart } from "./kept_contracts";
import type { VersionName } from "../environment/environment";

/** What a run needs of a {@link VersionAtStart}. */
interface VersionToRun extends Pick<VersionAtStart, "environment"> {
   toMake(): Promise<Parameters<VersionMaker["buildModels"]>[0]>;
}

/** The version to build and its file. `leftOut`: the files that it is built without. */
export interface ToRun {
   version: VersionToRun;
   file: VersionFile;
   leftOut: readonly FileLeftOut[];
}

/** `of`: what to build, for which a capture may ask the worker too. */
export async function runInputs(
   { environmentName, packageName, versionId }: VersionName,
   of: () => Promise<ToRun>,
   {
      maker,
      signal,
      isOutdated = () => false,
   }: {
      maker: Pick<VersionMaker, "buildModels">;
      signal?: AbortSignal;
      /** Whether a name in the file is read at another table by now. */
      isOutdated?(file: VersionFile): boolean;
   },
): Promise<BuildPlanInputs> {
   const made = async () => {
      const { version, file, leftOut } = await of();
      const { storedTables: stored } = file;
      if (!stored)
         throw new Error("The version's file plans no stored tables.");
      // No run could plan them either.
      if ("failed" in stored) throw new BadRequestError(stored.failed);
      const job = await version.toMake();
      const built = await maker.buildModels({ ...job, signal });
      if (leftOut.length > 0) {
         logger.warn("Not built: files that a run goes without", {
            environmentName,
            packageName,
            versionId,
            files: leftOut.map(({ path }) => path),
            why: leftOut.map(({ why }) => redactSecrets(why, "operator")),
         });
      }
      return { environment: version.environment, file, stored, built, leftOut };
   };
   const { environment, file, stored, built, leftOut } = await made().catch(
      (error: unknown) => {
         if (signal?.aborted) throw new BuildCancelledError();
         logger.warn("What a run builds could not be planned", {
            environmentName,
            packageName,
            versionId,
            error,
         });
         throw notPlanned(error);
      },
   );
   const connections = await connectionsNow(environment, stored.connections, {
      away: new Away(),
   });
   // An address holds the project of its connection, and not the table that it is built from.
   if (isOutdated(file)) {
      throw new RunNotPlannedError(
         "The connections of the environment lead a table name of the version to another table now, and the version is being compiled again for it.",
         { cause: undefined, isForNow: true },
      );
   }
   return {
      stored,
      settings: {
         environmentName,
         packageName,
         connection: (name) => connections.get(name),
      },
      built,
      leftOut,
   };
}

/** What a caller hears where the worker gave nothing. One that is its own says why. */
function notPlanned(cause: unknown): unknown {
   if (cause instanceof PackageLoadWorkerExitedError) {
      return new RunNotPlannedError(
         "The worker that plans what a run builds exited. The server may be short of memory; its log says more.",
         { cause, isForNow: true },
      );
   }
   if (cause instanceof PackageLoadTimeoutError) {
      return new RunNotPlannedError(
         `The worker that plans what a run builds ran past twice packageLoad.jobTimeoutMs (${cause.limitMs} ms in all) and was stopped. Raise PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS if the package needs longer.`,
         { cause, isForNow: true },
      );
   }
   if (cause instanceof NotMadeError) {
      return new RunNotPlannedError(cause.reason, {
         cause,
         isForNow: cause.triesAgain === true,
      });
   }
   return cause;
}
