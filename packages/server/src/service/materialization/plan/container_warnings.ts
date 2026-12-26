// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the schemas and datasets that a version's tables are placed in, and
 * read, are there: what a publish tells the author at once. Asked of the databases
 * at a publish, by a plan request and by a run, never at a start or a bind, which
 * take no table out of use for it. Pure: the caller reads the containers.
 */

import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import type { PackagePlan } from "../domain/package_plan";
import {
   missingContainerReason,
   readLocationsOf,
   spanningLocationsReason,
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReadings,
} from "../domain/target_containers";
import { notBuiltFinding } from "./build_plan";
import { namedTables } from "./plan_at_settings";
import type { StoredTables } from "./stored_tables";

/** Each container to ask for, once. */
export function containersToRead({ tables }: StoredTables): TargetContainer[] {
   const all = Object.values(tables).flatMap(({ target, reads = [] }) =>
      target ? [target, ...reads] : reads,
   );
   return [...new Map(all.map((c) => [targetContainerKey(c), c])).values()];
}

/** Under each table's own `*-not-built` code. A container that could not be read warns of nothing. */
export function containerWarnings(
   plan: PackagePlan<PackageAnnotationFinding>,
   { tables }: StoredTables,
   readings: TargetContainerReadings,
): PackageAnnotationFinding[] {
   const named = namedTables(plan);
   const warning = (
      sourceID: string,
      reason: "container_not_found" | "cross_connection_location",
      why: string,
   ): PackageAnnotationFinding => {
      const { refused: _refused, ...finding } = notBuiltFinding(
         named,
         sourceID,
         reason,
         why,
         "since a run that builds it fails",
      );
      return { ...finding, reason, plannedSourceID: sourceID };
   };
   const planned = Object.entries(plan.plan?.sources ?? {});
   const missing = planned.flatMap(([sourceID, { dialect }]) => {
      const target = tables[sourceID]?.target;
      const reading = target && readings[targetContainerKey(target)];
      if (!reading || "found" in reading || "unread" in reading) return [];
      const why = missingContainerReason(target, dialect ?? "", reading);
      return [warning(sourceID, "container_not_found", why)];
   });
   const spanning = planned.flatMap(([sourceID]) => {
      const locations = readLocationsOf(
         tables[sourceID]?.reads ?? [],
         readings,
      );
      return locations.length < 2
         ? []
         : [
              warning(
                 sourceID,
                 "cross_connection_location",
                 spanningLocationsReason(locations),
              ),
           ];
   });
   return [...missing, ...spanning];
}
