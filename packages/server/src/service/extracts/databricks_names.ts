// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Databricks connection's workspace host as the workspace it names, for an
 * extract's connection identity. Its table paths and default catalog and
 * schema are read by `quoting.ts`'s `TablePath` (`catalogParse`,
 * `settingName`).
 */

/**
 * A workspace host as the workspace it names: lower-cased, with any scheme,
 * userinfo, path, query, trailing dot and the default `:443` dropped, so
 * `https://ADB-1.azuredatabricks.net/` and `adb-1.azuredatabricks.net` name
 * one workspace. Undefined for an unset or blank setting. The HTTP path
 * (which SQL warehouse or cluster runs the query) is never part of it: it is
 * compute, not data.
 */
export function databricksHostName(
   host: string | null | undefined,
): string | undefined {
   if (host === undefined || host === null) return undefined;
   const name = host
      .trim()
      .toLowerCase()
      .replace(/^[a-z][a-z0-9+.-]*:\/\//, "")
      .replace(/^[^/@]*@/, "")
      .replace(/[/?#].*$/, "")
      .replace(/:443$/, "")
      .replace(/\.$/, "");
   return name === "" ? undefined : name;
}
