// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy's same-catalog move, held to a package's extract targets.
 *
 * The move rewrites a managed connection's `.table('<path>')` in a served
 * copy's text to the destination's name for it, `main` by default
 * (materialization/serve/same_catalog_reads.ts): text the binding never
 * sees, so a reader of a declared target would be moved to `main.<target>`,
 * whatever table of that name exists there. These wrap the move's two checks
 * (`managedTablePathRefusal` at the move, `sameCatalogTablesReadable` before
 * each query) so neither admits a declared target's name in `main`; the
 * copy then leaves the join out, and the reader answers from the bound model.
 */

import type { MalloyConfig } from "@malloydata/malloy";
import { MAIN_ONLY } from "../connection_type";
import { destinationTablePath } from "../materialization/domain/destination_table_path";
import { extractBinderOf } from "./extract_binding";

/** The two checks of the move, as the served copy's host supplies them. */
interface SameCatalogMovePorts<R> {
   managedTablePathRefusal: (
      path: string,
      connection: string,
      schemas: ReadonlySet<string>,
   ) => Promise<string | undefined>;
   sameCatalogTablesReadable: (
      config: MalloyConfig,
      read: R,
   ) => Promise<boolean>;
}

/**
 * `ports` with a declared target's name in `main` refused at the move and
 * failed at the recheck, for the package whose config `packageConfig` names;
 * a package with no extract binder keeps them as they are.
 */
export function withExtractTargetsDenied<
   R extends {
      connection: string;
      tables: readonly (readonly [string, string, string])[];
   },
>(
   ports: SameCatalogMovePorts<R>,
   packageConfig: () => object | undefined,
): SameCatalogMovePorts<R> {
   const targets = async (connection: string) => {
      const declared =
         await extractBinderOf(packageConfig())?.targetsOf(connection);
      // "every": the package's declarations could not be read, so every
      // table of `main` is denied rather than none.
      return {
         every: declared === "every",
         has: (table: string) =>
            declared === "every" || (declared?.has(table) ?? false),
      };
   };
   return {
      ...ports,
      managedTablePathRefusal: async (path, connection, schemas) => {
         const placed = destinationTablePath(path, {
            connection,
            destination: "x",
            schemas: MAIN_ONLY,
         });
         const [, schema, table] = placed?.split(".") ?? [];
         const declared = await targets(connection);
         if (
            schema?.toLowerCase() === "main" &&
            declared.has(table.toLowerCase())
         ) {
            return declared.every
               ? `'${path}', a table of ${connection}'s main, which is not read while the package's #(extract) declarations cannot be read`
               : `'${path}', the declared extract target ${connection}.${table}, which is read only from its extract`;
         }
         return ports.managedTablePathRefusal(path, connection, schemas);
      },
      sameCatalogTablesReadable: async (config, read) => {
         const declared = await targets(read.connection);
         if (
            read.tables.some(
               ([, schema, table]) =>
                  schema.toLowerCase() === "main" &&
                  declared.has(table.toLowerCase()),
            )
         ) {
            return false;
         }
         return ports.sameCatalogTablesReadable(config, read);
      },
   };
}
