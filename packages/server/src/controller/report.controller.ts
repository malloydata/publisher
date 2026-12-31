// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { assertEnvironmentWritable } from "../service/logs/builtin_environment";
import { components } from "../api";
import {
   BadRequestError,
   CompileRefusedError,
   EnvironmentNotFoundError,
   FrozenConfigError,
   InstalledFromLocationError,
   InvalidModelPathError,
   PackageLoadTimeoutError,
   PackageNotFoundError,
   PackageVersionError,
   ReportNotFoundError,
   WriteConflictError,
   WriteRollbackFailedError,
   WriteRolledBackError,
   WriteVerifyError,
} from "../errors";
import {
   recordReportWrite,
   type ReportLayout,
   type ReportWriteOutcome,
   type ReportWriteReason,
} from "../service/reports/report_metrics";
import { assertSafeRelativeModelPath } from "../path_safety";
import { withCompileReason } from "../model_compiles";
import {
   carriesArtifactTag,
   readReportTagOfText,
   reportWritePathProblem,
} from "../service/reports/report";
import {
   annotationLimitProblem,
   assertAnnotationsWithinLimits,
} from "../service/compile/annotation_size";
import { formatProblem } from "../service/core/query_text";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import type { Package } from "../service/package/package";
import { loadedPackage } from "./loaded_package";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../service/core/identity";
import { NO_MODEL_READ_PARTS } from "../service/package/model";
import { sha256Hex } from "../service/address/digest";
import { packageToAnswer, withModel } from "../service/package/load_package";

type ApiReport = components["schemas"]["Report"];
type ApiReportManifest = components["schemas"]["ReportManifest"];
type ApiModelSourceWrite = components["schemas"]["ModelSourceWriteRequest"];
type ApiModelSourceWriteResult =
   components["schemas"]["ModelSourceWriteResult"];

/**
 * Whether the write path may replace the file at `modelPath`: its on-disk text
 * carries an artifact tag and the loaded package reads it as a report (served,
 * tileless, or invalid, since saving the fix is how an invalid one recovers).
 */
function currentIsAReport(
   current: string,
   loaded: Package | undefined,
   modelPath: string,
): boolean {
   return (
      carriesArtifactTag(current) &&
      loaded?.isWritableReport(modelPath) === true
   );
}

/** A 400 raised by the write path, carrying the `reason` it is counted under. */
class ReportWriteRefusedError extends BadRequestError {
   constructor(
      readonly reason: ReportWriteReason,
      message: string,
   ) {
      super(message);
   }
}

/**
 * The outcome and reason a write-path error is counted under. Read from the
 * error's type rather than set at each throw site, so a new branch cannot be
 * forgotten. Every refusal shares outcome `refused` (nothing was written).
 */
export function reportWriteOutcomeOf(error: Error): {
   outcome: ReportWriteOutcome;
   reason: ReportWriteReason;
} {
   if (error instanceof WriteConflictError)
      return { outcome: "conflict", reason: "conflict" };
   if (error instanceof CompileRefusedError)
      return { outcome: "compile_failed", reason: "compile_failed" };
   if (error instanceof WriteRollbackFailedError)
      return { outcome: "rollback_failed", reason: "reload_failed" };
   // A reload that ran out of time after the write is rolled back too, and
   // answers 504. One that ran out before anything was written (a cold
   // package's first load) rolled nothing back.
   if (
      error instanceof WriteRolledBackError ||
      (error instanceof PackageLoadTimeoutError &&
         error.rolledBack !== undefined)
   )
      return { outcome: "rolled_back", reason: "reload_failed" };
   const reason: ReportWriteReason =
      error instanceof InstalledFromLocationError ||
      (error instanceof PackageVersionError &&
         error.reason === "PACKAGE_IS_VERSIONED")
         ? "versioned"
         : error instanceof ReportWriteRefusedError
           ? error.reason
           : error instanceof InvalidModelPathError
             ? "invalid_path"
             : error instanceof FrozenConfigError
               ? "frozen_config"
               : error instanceof EnvironmentNotFoundError ||
                   error instanceof PackageNotFoundError
                 ? "not_found"
                 : error instanceof BadRequestError
                   ? "bad_request"
                   : "other";
   return { outcome: "refused", reason };
}

/** SHA-256 of a file's text, hex: what a caller hands back as `expectedHash`. */
export const contentHashOf = (text: string): string => sha256Hex(text);

/**
 * A package's reports: two read routes over load-time state, and the builder's
 * save. There is deliberately no run endpoint: tiles run through the ordinary
 * `POST …/models/{path}/query` with `givens`, so every query governance check
 * applies.
 */
export class ReportController {
   private environmentStore: PackageLookup & ConfigFreezeReader;

   constructor(environmentStore: PackageLookup & ConfigFreezeReader) {
      this.environmentStore = environmentStore;
   }

   /** Every report in the package, of either layout, by path. */
   public async listReports(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiReport[]> {
      const p = await loadedPackage(
         this.environmentStore,
         environmentName,
         packageName,
         versionId,
      );
      return p.listReports();
   }

   /** One report by its path in the package. */
   public async getReport(
      environmentName: string,
      packageName: string,
      reportPath: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiReportManifest> {
      const p = await loadedPackage(
         this.environmentStore,
         environmentName,
         packageName,
         versionId,
      );
      const report =
         typeof reportPath === "string" && reportPath.length > 0
            ? await p.getReport(reportPath)
            : undefined;
      if (!report) {
         throw new ReportNotFoundError(
            `Report ${reportPath} does not exist in package ${packageName}`,
         );
      }
      return report;
   }

   /**
    * Write a report file into the package and serve it: the builder's save
    * (docs/reports.md, "The write path"). Compiles the text as the file and
    * refuses without writing if it fails; then, under one hold of the package
    * lock, checks the precondition, writes atomically and reloads, restoring
    * the previous text if the reload does not serve the file as a report, so
    * a save never leaves the package serving less than it did.
    *
    * `expectedHash` is the hash of the text the caller opened (409 if it
    * changed). Omitting it means "create", which also 409s on an existing
    * file, so no caller gets an unconditional overwrite by leaving it out.
    */
   public async putReportSource(
      environmentName: string,
      packageName: string,
      modelPath: string,
      body: ApiModelSourceWrite,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiModelSourceWriteResult> {
      // One record per attempt, including the throws.
      const startedAt = Date.now();
      // Tolerates a non-string path or source (writeReportSource 400s). A body
      // the cheap refusals turn away is not scanned and counts as grid.
      const tag =
         typeof modelPath === "string" &&
         typeof body?.source === "string" &&
         !this.environmentStore.publisherConfigIsFrozen &&
         reportWritePathProblem(modelPath) === undefined &&
         annotationLimitProblem([body.source]) === undefined
            ? readReportTagOfText(body.source)
            : undefined;
      const layout: ReportLayout =
         tag?.status === "report" ? tag.layout : "grid";
      try {
         const result = await withCompileReason("edit", () =>
            this.writeReportSource(
               environmentName,
               packageName,
               modelPath,
               body,
               versionId,
            ),
         );
         recordReportWrite(
            result.created ? "created" : "replaced",
            "none",
            Date.now() - startedAt,
            layout,
         );
         return result;
      } catch (error) {
         const { outcome, reason } = reportWriteOutcomeOf(error as Error);
         recordReportWrite(outcome, reason, Date.now() - startedAt, layout);
         throw error;
      }
   }

   private async writeReportSource(
      environmentName: string,
      packageName: string,
      modelPath: string,
      body: ApiModelSourceWrite,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiModelSourceWriteResult> {
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "writing a report",
         'Cannot write a report: publisher.config.json has "frozenConfig": true.',
      );
      try {
         assertSafeRelativeModelPath(modelPath);
      } catch (error) {
         throw new ReportWriteRefusedError(
            "invalid_path",
            (error as Error).message,
         );
      }
      const pathProblem = reportWritePathProblem(modelPath);
      if (pathProblem)
         throw new ReportWriteRefusedError("invalid_path", pathProblem);
      if (typeof body?.source !== "string") {
         throw new ReportWriteRefusedError(
            "missing_source",
            "The request body needs a `source`: the whole file's Malloy text.",
         );
      }
      assertAnnotationsWithinLimits([body.source]);
      // An untagged file is a model that other files may import, not a
      // report. A tag that does not parse, or that sets `kind=`, passes here so
      // the compile below refuses it with the lint's fix.
      if (!carriesArtifactTag(body.source)) {
         throw new ReportWriteRefusedError(
            "untagged",
            `\`${modelPath}\` has no artifact tag (\`## artifact { layout="grid" … }\` ` +
               `or \`## artifact { layout="linear" … }\`), so it is not a report. ` +
               `Only a report can be written here.`,
         );
      }
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      // A published version is immutable, so a package that has versions takes
      // no in-place write whatever version is named; one with none has no
      // version to name (404).
      const versions = environment.getVersionService();
      if (versions && (await versions.isVersioned(packageName))) {
         throw new PackageVersionError(
            "PACKAGE_IS_VERSIONED",
            `Package ${packageName} has published versions, which are immutable. Change the file in the package's source and publish a new version.`,
         );
      }
      await versions?.resolve(packageName, versionId.requested());
      // Loads the package, or 404s.
      const target = await packageToAnswer(
         environment,
         parsePackageName(packageName),
      );
      // A package installed from a location is fetched again from it on
      // reload, which replaces its files: a report written here would be lost,
      // since package storage does not keep API writes apart from the fetched
      // copy.
      const installedFrom = target.getPackageMetadata().location;
      if (installedFrom) {
         throw new InstalledFromLocationError(
            `Package ${packageName} was installed from ${installedFrom}, and a reload fetches it again from there, which would discard a report written here. Add the report to the package's source and reload it, or publish it as a version.`,
         );
      }

      const { problems } = await environment.compileSource(
         packageName,
         modelPath,
         body.source,
         false,
         undefined,
         "file",
      );
      const errors = problems.filter((problem) => problem.severity === "error");
      if (errors.length > 0) {
         throw new CompileRefusedError(
            `The report does not compile, so it was not written: ` +
               errors.map(formatProblem).join("; "),
         );
      }

      // Compiling stays outside the package lock: the lock is not reentrant,
      // and the proposed text compiles the same whatever is on disk.
      const { previous } = await environment.writeModelFileTransactional(
         packageName,
         modelPath,
         body.source,
         (current, loaded) => {
            // A create needs the path free. Any file there, report or not,
            // is a conflict, so a caller choosing a name can try the next.
            if (body.expectedHash === undefined) {
               if (current !== undefined)
                  throw new WriteConflictError(
                     `\`${modelPath}\` already exists in the package, so nothing ` +
                        `was written. Choose another path, or, to replace a report, ` +
                        `send the \`expectedHash\` of the text you opened.`,
                     "FILE_EXISTS",
                  );
               return;
            }
            // A tagged write must not turn an existing model into a report.
            if (
               current !== undefined &&
               !currentIsAReport(current, loaded, modelPath)
            )
               throw new ReportWriteRefusedError(
                  "not_a_report",
                  `\`${modelPath}\` exists in the package and is not a report: ` +
                     `it is a model (or a file other models import), so it was ` +
                     `not overwritten.`,
               );
            const currentHash =
               current === undefined ? undefined : contentHashOf(current);
            if (currentHash !== body.expectedHash)
               throw new WriteConflictError(
                  current === undefined
                     ? `\`${modelPath}\` no longer exists in the package, so the text you ` +
                       `opened cannot be updated. Re-open it before saving.`
                     : `\`${modelPath}\` changed in the package since you opened it. ` +
                       `Re-open it and reapply your change; nothing was written.`,
               );
         },
         // A reload that fails to compile keeps the last good model serving
         // and marks the package stale rather than throwing, so the file just
         // written is asked for directly.
         async (reloaded) => {
            await withModel(reloaded, modelPath, async (written) => {
               if (!written)
                  throw new WriteVerifyError(
                     `\`${modelPath}\` is not in the reloaded package`,
                  );
               // Only whether it compiled: no larger part of the read is built.
               await written.getModel(NO_MODEL_READ_PARTS).catch((cause) => {
                  throw new WriteVerifyError(
                     `\`${modelPath}\` did not compile once the package reloaded`,
                     { cause },
                  );
               });
            });
            // A grid report with no tiles yet is the builder's to save but not
            // served, so "a report" is the test, not "served".
            if (!reloaded.isReport(modelPath))
               throw new WriteVerifyError(
                  `\`${modelPath}\` is not served as a report once the package reloads`,
               );
         },
      );
      return {
         resource: `/api/v0/environments/${environmentName}/packages/${packageName}/models/${modelPath}`,
         path: modelPath,
         contentHash: contentHashOf(body.source),
         created: previous === undefined,
      };
   }
}
