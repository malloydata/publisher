// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a connection reads a table that a model asks it for, by its settings alone.
 * Pure: no connection is asked, and no contract.
 */

import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   inOwnCatalog,
   underBigQueryProject,
} from "../connections/connection_type";
import { destinationTablePath } from "../materialization/domain/destination_table_path";
import type { ConnectionReads } from "./contract_schemas";

/**
 * A connection as a package reads through it. `movesTo` is there only for a package
 * that is bound for extracts there: another one reads the connection's own tables.
 */
export type ReadsThrough = Omit<ConnectionReads, "extractAddresses">;

export type Place =
   | { at: string }
   /** The settings lead the name to no table. */
   | { at: null }
   /**
    * The settings cannot say. `placeholder`: as far as they do, where only the
    * credential of a BigQuery connection names the project.
    */
   | { undetermined: true; placeholder?: string };

/** What the client of BigQuery has for a project until it has asked for it. */
const PROJECT_UNSAID = "{{projectId}}";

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

/** Whether `on` reads the table that is asked for as `asked` at `held`, where it was read. */
export function leadsTo(
   on: ReadsThrough,
   asked: string,
   held: string,
): "there" | "undetermined" | { now: string | null } {
   const place = whereRead(on, asked);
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
