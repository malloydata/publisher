// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a connection reads a table that a model asks it for, by its settings alone.
 * Pure: no connection is asked, and no contract.
 */

import {
   inOwnCatalog,
   PACKAGE_SANDBOX_CONNECTION,
   underBigQueryProject,
} from "../connections/connection_type";
import {
   destinationTablePath,
   type DestinationMove,
} from "../materialization/domain/destination_table_path";

/**
 * A connection as a package reads through it. With `movesTo`, as one that is bound for
 * extracts there: another package reads the connection's own tables.
 */
export interface ReadsThrough {
   name: string;
   connectionType?: string;
   /**
    * On a BigQuery connection, the project its configuration names for a table
    * written without one (`bigQueryDefaultProject`). Absent on any other, and
    * where only the credential says it.
    */
   bigQueryProject?: string;
   /** How it moves an ordinary table to its storage destination, when it does. */
   movesTo?: DestinationMove;
}

type Place =
   | { at: string }
   /** The settings lead the name to no table. */
   | { at: null }
   /**
    * The settings cannot say. `placeholder`: as far as they do, where only the
    * credential of a BigQuery connection names the project.
    */
   | { undetermined: true; placeholder?: string };

/** What the client of BigQuery has for a project until it has asked for it. */
export const PROJECT_UNSAID = "{{projectId}}";

/** Where `on` reads the table that is asked for as `asked`. */
export function whereRead(on: ReadsThrough, asked: string): Place {
   if (on.name === PACKAGE_SANDBOX_CONNECTION) return { at: asked };
   if (on.movesTo) {
      return { at: destinationTablePath(asked, on.movesTo) ?? null };
   }
   switch (on.connectionType) {
      case "bigquery": {
         const { bigQueryProject = PROJECT_UNSAID } = on;
         const at = underBigQueryProject(bigQueryProject, asked);
         if (at === undefined) return { at: asked };
         return on.bigQueryProject === undefined
            ? { undetermined: true, placeholder: at }
            : { at };
      }
      case "ducklake":
         return { at: inOwnCatalog(on.name, asked) };
      // What the server at the other end is configured to do, it alone knows.
      case "publisher":
         return { undetermined: true };
      default:
         return { at: asked };
   }
}

/**
 * Whether `on` reads the table that is asked for as `asked` at `held`, where it was read.
 * `movesTo` is given wherever the connection has a storage destination: a table that was
 * read in the connection's own catalog is of a package that nothing moves.
 */
export function leadsTo(
   { movesTo, ...on }: ReadsThrough,
   asked: string,
   held: string,
): "there" | "undetermined" | { now: string | null } {
   const isOwn = held === inOwnCatalog(on.name, asked);
   const place = whereRead(isOwn ? on : { ...on, movesTo }, asked);
   if ("undetermined" in place) {
      // The credential's project, before and after: which one it is, nothing says.
      return held === (place.placeholder ?? asked) ? "there" : "undetermined";
   }
   if (place.at === held) return "there";
   // It may be the project that the settings name since.
   const unsaid =
      on.connectionType === "bigquery" &&
      underBigQueryProject(PROJECT_UNSAID, asked) === held;
   return unsaid ? "undetermined" : { now: place.at };
}
