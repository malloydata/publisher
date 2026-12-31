// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `versionId` a request carries, read before anything is looked up: the
 * `latest` alias and the semver check. A leaf of core/, so a request's
 * identity (identity.ts) and the version registry both read it.
 */

import { PackageVersionError } from "../../errors";
import { isSemver } from "../../semver";

/** The `versionId` that names a package's `latest`, as omitting it does. */
export const LATEST_VERSION_ALIAS = "latest";

/**
 * A `versionId` as a request carries it, normalized: absent, `""`, null and
 * `latest` all mean "no version", which serves the package's `latest`. A value
 * that is not a semantic version is refused with 400, so a malformed value is
 * told apart from a version that does not exist.
 */
export function requestedVersionId(raw: unknown): string | undefined {
   if (
      raw === undefined ||
      raw === null ||
      raw === "" ||
      raw === LATEST_VERSION_ALIAS
   ) {
      return undefined;
   }
   if (typeof raw !== "string" || !isSemver(raw)) {
      throw new PackageVersionError(
         "VERSION_ID_INVALID",
         `versionId ${echo(raw)} is not a semantic version such as "1.2.0" or "1.2.0-rc1".`,
      );
   }
   return raw;
}

/** A short rendering of a refused value: never more than 64 characters. */
function echo(raw: unknown): string {
   const text = JSON.stringify(raw) ?? String(raw);
   return text.length > 64 ? `${text.slice(0, 61)}...` : text;
}
