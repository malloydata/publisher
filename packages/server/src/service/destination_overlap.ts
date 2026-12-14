// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether an environment connection reaches a storage destination's tables.
 *
 * A destination holds stored tables under readable names, gated sources'
 * included (every caller's rows, ungated, the gate re-applied only when
 * Publisher reads them), and models cannot name a destination. A connection
 * a model can name that targets the same DuckLake (its catalog database and
 * metadata schema, or its data path) can, so any package could read another
 * package's gated rows straight from the table. Publisher cannot stop that
 * configuration; it warns at environment load, and the docs say never to do
 * it (docs/security-posture.md). Only a `readableSchemas` entry naming the
 * destination's schema is refused ({@link refuseListedDestinationSchema}).
 *
 * Cheap and conservative: only a DuckLake connection is compared, by its
 * catalog database and metadata schema and by its data path (the
 * comparison is the registry entry's, dialects/ducklake.ts). A DuckDB
 * connection that attaches the destination through `setupSQL`, or a
 * connection that reads its data files directly, is not detected.
 *
 * Pure.
 */

import type { components } from "../api";
import { BadRequestError } from "../errors";
import { managedSchemas, normalizeReadableSchemas } from "./connection_type";
import { connectionDialectOf } from "./dialects";
import {
   DEFAULT_DESTINATION_SCHEMA,
   destinationSchemaOf,
} from "./materialization/domain/storage_table_path";

type ApiConnection = components["schemas"]["Connection"];

/** Why `connection` reaches `destination`'s tables, or undefined when this check finds no overlap, and whether it is the same catalog. Only two connections of one type whose registry entry can compare them (DuckLake's) are compared. */
function overlapOf(
   connection: ApiConnection,
   destination: ApiConnection,
): { reason: string; sameCatalog: boolean } | undefined {
   const overlap = connectionDialectOf(destination.type)?.destination?.overlap;
   if (overlap === undefined || connection.type !== destination.type) {
      return undefined;
   }
   return overlap(connection, destination);
}

/** Every connection that reaches a destination, with why, whether it names the same catalog, the destination's build schema, and whether the connection can read that schema. */
export function destinationOverlaps(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): {
   connection: string;
   destination: string;
   schema: string;
   reason: string;
   sameCatalog: boolean;
   readable: boolean;
   listsDestinationSchema?: string;
}[] {
   const out: ReturnType<typeof destinationOverlaps> = [];
   for (const connection of connections) {
      for (const destination of destinations) {
         const found = overlapOf(connection, destination);
         if (found) {
            const { reason, sameCatalog } = found;
            const schema = destinationSchemaOf(destination);
            out.push({
               connection: connection.name ?? "",
               destination: destination.name ?? "",
               schema,
               reason,
               sameCatalog,
               // A managed read-only view's credential and schema list stop at `main` and its readableSchemas.
               readable:
                  !(
                     connection.managed === true &&
                     connection.ducklakeConnection?.readOnly !== false
                  ) ||
                  managedSchemas(
                     connection.ducklakeConnection?.readableSchemas,
                  ).has(schema.toLowerCase()),
               // A schema name is the destination's only on its own catalog; DuckDB matches schema names regardless of case.
               ...(sameCatalog &&
               normalizeReadableSchemas(
                  connection.ducklakeConnection?.readableSchemas,
               )?.some((name) => name.toLowerCase() === schema.toLowerCase())
                  ? { listsDestinationSchema: schema }
                  : {}),
            });
         }
      }
   }
   return out;
}

/**
 * Refuses a destination whose build schema a managed connection on its catalog
 * also reads as the database's own: a `readableSchemas` entry naming it, or
 * `main`, which a destination with no `destinationSchema` builds into and
 * every managed connection reads (docs/ducklake.md). Such a schema would hold
 * Publisher's tables and the database's own at once, so neither a listing nor
 * model text's read scope (`withExtractSchemas`, K-5) could tell them apart.
 */
export function refuseListedDestinationSchema(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): void {
   const overlaps = destinationOverlaps(connections, destinations);
   const managed = new Set(
      connections.filter((c) => c.managed === true).map((c) => c.name ?? ""),
   );
   const inMain = overlaps.find(
      (overlap) =>
         overlap.sameCatalog &&
         managed.has(overlap.connection) &&
         overlap.schema.toLowerCase() === DEFAULT_DESTINATION_SCHEMA,
   );
   if (inMain) {
      throw new BadRequestError(
         `Storage destination "${inMain.destination}" builds into schema "${inMain.schema}" of the catalog managed connection "${inMain.connection}" reads as the database's own: a destination that shares its catalog with a managed connection sets ducklakeConnection.destinationSchema to a schema of its own, not main. Set destinationSchema (create the schema first with PUT /catalogs/{catalog}/schemas/{schema}).`,
      );
   }
   const listed = overlaps.find((overlap) => overlap.listsDestinationSchema);
   if (listed) {
      throw new BadRequestError(
         `Connection "${listed.connection}" lists schema "${listed.listsDestinationSchema}" in readableSchemas, which storage destination "${listed.destination}" builds into: a destination's schema is never listed in readableSchemas (a managed connection over its catalog reads it without the entry). Remove it from readableSchemas.`,
      );
   }
}

/**
 * `connections`, each managed DuckLake connection carrying the schemas the
 * storage destinations over its own catalog write extracts into
 * (`extractSchemas`, connection_type.ts `HeldConnection`), lower case and
 * sorted; any other connection without one. Those schemas hold Publisher's
 * own tables, which a reader of the database may read as it may a stored
 * table: the managed connection's SQL, listings and storage secret reach them
 * beside `main` and its `readableSchemas`, read-only like the rest.
 */
export function withExtractSchemas(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): ApiConnection[] {
   const byConnection = new Map<string, Set<string>>();
   for (const overlap of destinationOverlaps(connections, destinations)) {
      if (!overlap.sameCatalog) continue;
      const schemas = byConnection.get(overlap.connection) ?? new Set();
      schemas.add(overlap.schema.toLowerCase());
      byConnection.set(overlap.connection, schemas);
   }
   return connections.map((connection) => {
      const { extractSchemas: _previous, ...rest } =
         connection as ApiConnection & { extractSchemas?: string[] };
      const schemas =
         connection.managed === true
            ? byConnection.get(connection.name ?? "")
            : undefined;
      return schemas && schemas.size > 0
         ? ({ ...rest, extractSchemas: [...schemas].sort() } as ApiConnection)
         : (rest as ApiConnection);
   });
}

/** Whether every connection already carries the extract schemas `destinations` give it. */
export function extractSchemasCurrent(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): boolean {
   const next = withExtractSchemas(connections, destinations);
   return connections.every(
      (connection, i) =>
         JSON.stringify(
            (connection as { extractSchemas?: string[] }).extractSchemas ?? [],
         ) ===
         JSON.stringify(
            (next[i] as { extractSchemas?: string[] }).extractSchemas ?? [],
         ),
   );
}
