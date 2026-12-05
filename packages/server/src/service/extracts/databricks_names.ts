// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Databricks names, as an extract reads them: a table path
 * (`catalog.schema.table`) read strictly by Databricks' identifier rules
 * (`quoting.ts`: a backticked part may hold a dot, so `` `my.cat`.s.t ``
 * names three parts), and a connection's workspace host, default catalog and
 * default schema as the dataset they name. Unity Catalog (and the Hive
 * metastore) store names lower-cased and compare them case-insensitively,
 * quoted or not, so every part is lower-cased.
 */

import { readTablePath } from "../quoting";

/** The parts of `path`, lower-cased; undefined when it is not a well-formed dotted name. */
export function databricksNameParts(path: string): string[] | undefined {
   return readTablePath(path, "databricks", { strict: true })?.map((p) =>
      p.value.toLowerCase(),
   );
}

/**
 * A connection's `defaultCatalog` or `defaultSchema` as the catalog stores
 * the name: one identifier, lower-cased (`Sales` and `` `sales` `` are
 * `sales`). A value that is not one identifier is kept as written, as
 * `{ raw: value }`, so no identifier can equal it. Undefined for an unset or
 * blank setting.
 */
export function databricksSettingName(
   value: string | null | undefined,
): string | { readonly raw: string } | undefined {
   if (value === undefined || value === null || value.trim() === "") {
      return undefined;
   }
   const parts = databricksNameParts(value);
   return parts && parts.length === 1 ? parts[0] : { raw: value.trim() };
}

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
