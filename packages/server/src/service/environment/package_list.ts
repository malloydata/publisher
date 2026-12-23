// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One package as every package list answers it, from its stored record alone.
 * Nothing here reads what this server holds in memory, so a list answers the
 * same whether or not a package is loaded; `/status` reports runtime state.
 */

import type { components } from "../../api";
import type { PackageListRecord } from "../../storage/DatabaseInterface";
import { packageResource } from "../core/api_resource";
import { lastCompileField, lastReadFailureField } from "../core/last_compile";

export type PackageListEntry = components["schemas"]["PackageListEntry"] & {
   name: string;
};

/**
 * `record` as a list entry. `watched`: the package is served from its source
 * directory (launch configuration), whatever versions it also has, so it is
 * listed as a package with none.
 */
export function packageListEntryOf(
   environmentName: string,
   record: PackageListRecord,
   watched: boolean,
): PackageListEntry {
   const versioned = record.versioned && !watched;
   const facts = versioned ? record.latest : record.package;
   // One a request set wins over the version's own, as a read of the
   // package answers it (Environment.describePackage).
   const description = record.package.description ?? facts.description;
   return {
      name: record.name,
      resource: packageResource(environmentName, record.name),
      ...(versioned
         ? {
              versionId: record.latestVersion,
              latestVersion: record.latestVersion,
           }
         : {}),
      ...(description ? { description } : {}),
      ...(facts.location ? { location: facts.location } : {}),
      ...(facts.lastCompile
         ? { lastCompile: lastCompileField(facts.lastCompile) }
         : {}),
      ...(facts.lastReadFailureAt
         ? { lastReadFailure: lastReadFailureField(facts.lastReadFailureAt) }
         : {}),
   };
}
