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

/**
 * Reads the schema a DuckLake connection's catalog role resolves an unnamed
 * metadata schema to (its default schema), with one catalog read. Throws
 * when the read did not answer; a refusal by this server's session broker
 * is one ({@link refuseResolvedDestinationSchema} reads it as a check that
 * did not finish).
 */
export type CatalogDefaultSchemaReader = (
   connection: ApiConnection,
) => Promise<string>;

/** A pair the resolved check could not compare: its catalog read did not answer. */
export interface UnresolvedOverlap {
   connection: string;
   destination: string;
   /** Why the read did not answer, for the log; never the connection's text. */
   brokerRefused: boolean;
}

/** `connection` with its DuckLake catalog's `metadataSchema` set to `schema`. */
function withMetadataSchema(
   connection: ApiConnection,
   schema: string,
): ApiConnection {
   const ducklake = connection.ducklakeConnection!;
   return {
      ...connection,
      ducklakeConnection: {
         ...ducklake,
         catalog: { ...ducklake.catalog!, metadataSchema: schema },
      },
   } as ApiConnection;
}

const declaredMetadataSchema = (connection: ApiConnection) =>
   connection.ducklakeConnection?.catalog?.metadataSchema || "";

/**
 * {@link refuseListedDestinationSchema}, applied to the metadata schema each
 * side resolves to rather than the one it declares. A DuckLake connection
 * that leaves `metadataSchema` unset keeps its metadata in its catalog
 * role's default schema, so a managed connection with none and a
 * destination naming that schema (or the other way round) are one catalog,
 * which comparing the declared names misses. For each such pair on one
 * catalog database (only a connection a refusal can name: managed, or with
 * `readableSchemas`), the unset side's default is read once (`read`), and
 * the pair checked again with it: `main` resolved so fails as an explicit
 * one does. A read that does not answer (the session broker turning it
 * away, the catalog unreachable) leaves the pair unchecked, never refused:
 * it is returned, for the caller to log, and checked again on the next load
 * or update. Call it after the declared check, which it only adds to.
 */
export async function refuseResolvedDestinationSchema(
   connections: readonly ApiConnection[],
   destinations: readonly ApiConnection[],
   read: CatalogDefaultSchemaReader,
   isBrokerRefusal: (error: unknown) => boolean = () => false,
): Promise<UnresolvedOverlap[]> {
   const resolved = new Map<ApiConnection, Promise<string>>();
   const resolve = (side: ApiConnection) => {
      let answer = resolved.get(side);
      if (!answer) {
         answer = read(side);
         resolved.set(side, answer);
         // Read at most once; a failure is read by each pair that needs it.
         answer.catch(() => undefined);
      }
      return answer;
   };
   const unresolved: UnresolvedOverlap[] = [];
   for (const connection of connections) {
      if (
         connection.managed !== true &&
         !normalizeReadableSchemas(
            connection.ducklakeConnection?.readableSchemas,
         )?.length
      ) {
         continue;
      }
      for (const destination of destinations) {
         if (
            !connection.ducklakeConnection?.catalog ||
            !destination.ducklakeConnection?.catalog
         ) {
            continue;
         }
         const ownSchema = declaredMetadataSchema(connection);
         const destinationSchema = declaredMetadataSchema(destination);
         // Both named, or both unset: the declared check compared them.
         if ((ownSchema === "") === (destinationSchema === "")) continue;
         // One catalog database, whatever the metadata schemas say.
         const probe = "\u0000";
         if (
            !overlapOf(
               withMetadataSchema(connection, probe),
               withMetadataSchema(destination, probe),
            )?.sameCatalog
         ) {
            continue;
         }
         let schema: string;
         try {
            schema = await resolve(ownSchema === "" ? connection : destination);
         } catch (error) {
            unresolved.push({
               connection: connection.name ?? "",
               destination: destination.name ?? "",
               brokerRefused: isBrokerRefusal(error),
            });
            continue;
         }
         refuseListedDestinationSchema(
            connections.map((c) =>
               c === connection && ownSchema === ""
                  ? withMetadataSchema(c, schema)
                  : c,
            ),
            [
               destinationSchema === ""
                  ? withMetadataSchema(destination, schema)
                  : destination,
            ],
         );
      }
   }
   return unresolved;
}
