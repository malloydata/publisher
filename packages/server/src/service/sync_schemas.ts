// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A managed view is read-only, so the destination over its catalog makes a sync's schema, before the view attaches and scopes its storage secret to the schemas the catalog then holds.

import type { components } from "../api";
import { errorCodeOf } from "../error_code";
import { logger } from "../logger";
import { redactSecrets } from "../redaction";
import { normalizeReadableSchemas } from "./connection_type";
import { destinationOverlaps } from "./destination_overlap";
import { createStorageSchemas } from "./materialization";

type ApiConnection = components["schemas"]["Connection"];

export interface LandingSchemas {
   destination: ApiConnection;
   schemas: string[];
}

/** A destination's schemas that now exist, and which of them were absent. */
export interface LandedSchemas extends LandingSchemas {
   created: string[];
}

/** Each storage destination that writes the catalog of a managed connection listing any of `syncs`, with the syncs it must hold a schema for. */
export function landingSchemas(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
   syncs: readonly string[],
): LandingSchemas[] {
   const byDestination = new Map<string, Set<string>>();
   for (const overlap of destinationOverlaps(connections, destinations)) {
      const connection = connections.find((c) => c.name === overlap.connection);
      if (!overlap.sameCatalog || connection?.managed !== true) continue;
      // Not `main`, which the catalog holds and every managed connection reads.
      const listed = new Set(
         normalizeReadableSchemas(
            connection.ducklakeConnection?.readableSchemas,
         ),
      );
      const landing = byDestination.get(overlap.destination) ?? new Set();
      for (const sync of syncs) if (listed.has(sync)) landing.add(sync);
      if (landing.size > 0) byDestination.set(overlap.destination, landing);
   }
   return [...byDestination].map(([name, schemas]) => ({
      destination: destinations.find((d) => d.name === name)!,
      schemas: [...schemas].sort(),
   }));
}

/** The managed connections that list any of `syncs` as a schema they read: where a pipeline source of one lands. */
export function landingConnectionNames(
   connections: readonly ApiConnection[],
   syncs: readonly string[],
): string[] {
   return connections
      .filter((c) => {
         const listed = normalizeReadableSchemas(
            c.ducklakeConnection?.readableSchemas,
         );
         return c.managed === true && syncs.some((s) => listed?.includes(s));
      })
      .flatMap((c) => (c.name ? [c.name] : []));
}

/** The entries made whole; a failure is logged and its entry left out, since a build that finds a schema missing says so. */
export async function createSyncSchemas(
   landing: readonly LandingSchemas[],
   environment: { name: string; path: string },
): Promise<LandedSchemas[]> {
   const made: LandedSchemas[] = [];
   for (const entry of landing) {
      const name = entry.destination.name ?? "";
      try {
         const created = await createStorageSchemas({
            destinationName: name,
            destinationConnection: entry.destination,
            schemas: entry.schemas,
            environmentPath: environment.path,
         });
         made.push({ ...entry, created });
      } catch (error) {
         logger.warn("A sync's schema could not be created", {
            environmentName: environment.name,
            destinationName: name,
            schemas: entry.schemas,
            code: errorCodeOf(error),
            message: redactSecrets(
               error instanceof Error ? error.message : String(error),
               "operator",
            ),
         });
      }
   }
   return made;
}
