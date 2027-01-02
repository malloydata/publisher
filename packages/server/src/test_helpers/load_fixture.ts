// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Run as a child process by loads.integration.spec.ts: one admin load of a
 * table, so a case can kill the process while its COMMIT is in flight. The
 * catalog database's conninfo and the request are in the environment, out of
 * `ps`. Prints `DONE <json>` or `FAILED <message>` and exits 0.
 */
import { CatalogAdmin } from "../service/admin/catalog_admin";

const request = JSON.parse(process.env.LOAD_FIXTURE_REQUEST!) as {
   catalog: string;
   schema: string;
   table: string;
   body: unknown;
   key?: string;
};
const admin = new CatalogAdmin(
   {
      catalogDatabase: process.env.LOAD_FIXTURE_CONNINFO!,
   },
   "admin-only",
);

admin
   .loadTable(
      request.catalog,
      request.schema,
      request.table,
      request.body,
      request.key,
   )
   .then(
      (answer) => console.log(`DONE ${JSON.stringify(answer)}`),
      (error: Error) => console.log(`FAILED ${error.message}`),
   )
   .finally(() => process.exit(0));
