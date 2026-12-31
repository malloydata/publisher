// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyError } from "@malloydata/malloy";
import {
   InputsRefusedError,
   ModelCompilationError,
   ModelRefusedError,
   PackageLoadTimeoutError,
   PackageVersionError,
   QueryTimeoutError,
   ServiceUnavailableError,
   VersionFilesMissingError,
   VersionLoadRefusedError,
} from "../../errors";
import { isTransientDatabaseError } from "../../transient_database_errors";

/**
 * Whether a failed load or rebind of a version says the version itself
 * cannot load, so `/status` reports it (`load_failed`, `bind_failed`).
 * A failure that may pass on its own does not: a 503 (memory back-pressure,
 * the compile workers busy), a transient database error, a package-load
 * worker that timed out or exited, a load past its deadline
 * (`packageLoad.timeoutMs`, retried as the workers' 503), a timeout, or
 * files whose fetch failed and is backed off. Nor does an archive or a delete, which the version's
 * row reports.
 */
export function isVersionFault(error: unknown): boolean {
   // A refusal or compile error of the version's own text, decided before
   // any message is read: that text (a file name, a string literal) may
   // say anything, "timed out" included.
   if (
      error instanceof VersionLoadRefusedError ||
      error instanceof InputsRefusedError ||
      error instanceof ModelRefusedError ||
      error instanceof ModelCompilationError ||
      error instanceof MalloyError
   ) {
      return true;
   }
   if (error instanceof ServiceUnavailableError) return false;
   if (error instanceof QueryTimeoutError) return false;
   if (error instanceof PackageLoadTimeoutError) return false;
   if (error instanceof VersionFilesMissingError && error.retryable) {
      return false;
   }
   if (
      error instanceof PackageVersionError &&
      (error.reason === "VERSION_ARCHIVED" ||
         error.reason === "VERSION_NOT_FOUND")
   ) {
      return false;
   }
   if (isTransientDatabaseError(error)) return false;
   const message = error instanceof Error ? error.message : String(error);
   return !/^Package-load worker\b|\btimed out\b/i.test(message);
}
