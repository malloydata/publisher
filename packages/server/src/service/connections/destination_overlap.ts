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
 * comparison is the registry entry's, connections/types/ducklake.ts). A DuckDB
 * connection that attaches the destination through `setupSQL`, or a
 * connection that reads its data files directly, is not detected.
 *
 * Pure.
 */

import type { components } from "../../api";
import { BadRequestError } from "../../errors";
import { managedSchemas, normalizeReadableSchemas } from "./connection_type";
import { connectionDialectOf } from "./types";
import { effectiveMetadataSchema } from "./types/ducklake";
import {
   DEFAULT_DESTINATION_SCHEMA,
   destinationSchemaOf,
} from "../materialization/domain/storage_table_path";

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

/**
 * The DuckLake destinations whose metadata schema is `lake`'s, at whatever
 * database address: for a caller that must not miss one.
 */
export function destinationsInSchemaOf(
   lake: ApiConnection,
   destinations: readonly ApiConnection[],
): string[] {
   const schema = (c: ApiConnection) =>
      effectiveMetadataSchema(c.ducklakeConnection?.catalog?.metadataSchema);
   return destinations
      .filter((d) => d.type === lake.type && schema(d) === schema(lake))
      .map((d) => d.name ?? "");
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
 * Each storage destination that builds into `main` (no `destinationSchema`,
 * an empty one, or `main`) on the catalog of a managed connection, which
 * reads `main` as the database's own (docs/ducklake.md). Such a destination's
 * tables (extracts and stored tables) sit beside the database's own, so model text's read scope (K-5)
 * cannot tell them apart: they are not protected from other packages' model
 * text, and `main` is never counted as a Publisher schema
 * ({@link withExtractSchemas}), so the package's own `main` reads keep
 * loading. 0.25.1 warned `destination-builds-into-main`; from 0.26.0
 * {@link refuseListedDestinationSchema} refuses it, failing the
 * environment's load.
 */
export function destinationsInManagedMain(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): { connection: string; destination: string }[] {
   const managed = new Set(
      connections.filter((c) => c.managed === true).map((c) => c.name ?? ""),
   );
   return destinationOverlaps(connections, destinations)
      .filter(
         (overlap) =>
            overlap.sameCatalog &&
            managed.has(overlap.connection) &&
            overlap.schema.toLowerCase() === DEFAULT_DESTINATION_SCHEMA,
      )
      .map(({ connection, destination }) => ({ connection, destination }));
}

/**
 * Refuses a destination whose build schema a managed connection on its
 * catalog also reads as the database's own: `main`
 * ({@link destinationsInManagedMain}), or a `readableSchemas` entry naming it
 * (a managed connection over the catalog reads a destination's schema
 * without the entry, `withExtractSchemas`).
 */
export function refuseListedDestinationSchema(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
): void {
   const [inMain] = destinationsInManagedMain(connections, destinations);
   if (inMain) {
      throw new BadRequestError(
         `Storage destination "${inMain.destination}" builds into main, the schema managed connection "${inMain.connection}" reads as the database's own, where its tables in main (extracts and stored tables) would not be protected from other packages' model text: a destination that shares its catalog with a managed connection sets ducklakeConnection.destinationSchema to a schema of its own, not main. Set destinationSchema (create the schema first with PUT /catalogs/{catalog}/schemas/{schema}).`,
      );
   }
   const overlaps = destinationOverlaps(connections, destinations);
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
      // `main` is the database's own, whatever a destination builds there
      // (destinationsInManagedMain): never a Publisher schema.
      if (
         !overlap.sameCatalog ||
         overlap.schema.toLowerCase() === DEFAULT_DESTINATION_SCHEMA
      ) {
         continue;
      }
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
