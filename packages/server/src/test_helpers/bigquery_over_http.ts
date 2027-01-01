// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery for specs, on this machine: Google's own client asks it in place of the
 * real one wherever `BIGQUERY_EMULATOR_HOST` is its address. It knows `tables`, each
 * with the one column `id`, describes them, and dry-runs a query over them. A query that
 * is to run is refused: the spec reads in `ran` that it was sent.
 */

import { GoogleAuth } from "google-auth-library";

export interface BigQueryOverHttp {
   readonly host: string;
   /** The SQL that was sent to run, but for a read of BigQuery's own catalog. */
   readonly ran: string[];
   stop(): void;
}

const SCHEMA = { fields: [{ name: "id", type: "INTEGER", mode: "NULLABLE" }] };

const failed = (status: number, reason: string) =>
   Response.json(
      {
         error: {
            code: status,
            message: reason,
            errors: [{ reason, message: reason }],
         },
      },
      { status },
   );

/** Google's client asks without a credential, for the project `p-0`, until the result is called. */
export function askedWithoutCredential(): () => void {
   const google = GoogleAuth.prototype;
   const { authorizeRequest, getProjectId } = google;
   google.authorizeRequest = async (request) => request;
   google.getProjectId = (async () => "p-0") as typeof getProjectId;
   return () => Object.assign(google, { authorizeRequest, getProjectId });
}

/** `tables`: as `project.dataset.table`. */
export function bigQueryOverHttp(tables: readonly string[]): BigQueryOverHttp {
   const ran: string[] = [];
   const referenced = (sql: string) =>
      tables
         .filter((table) => sql.replaceAll("`", "").includes(table))
         .map((table) => {
            const [projectId, datasetId, tableId] = table.split(".");
            return { projectId, datasetId, tableId };
         });
   const server = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      async fetch(request) {
         const { pathname } = new URL(request.url);
         const table = /projects\/([^/]+)\/datasets\/([^/]+)\/tables\/([^/]+)$/
            .exec(pathname)
            ?.slice(1)
            .join(".");
         if (table !== undefined) {
            return tables.includes(table)
               ? Response.json({ type: "TABLE", schema: SCHEMA })
               : failed(404, "notFound");
         }
         if (request.method !== "POST" || !pathname.endsWith("/jobs")) {
            return failed(404, "notFound");
         }
         // The client compresses what it sends.
         const sent = Bun.gunzipSync(await request.arrayBuffer());
         const { configuration } = JSON.parse(
            new TextDecoder().decode(sent),
         ) as {
            configuration: { dryRun?: boolean; query: { query: string } };
         };
         const sql = configuration.query.query;
         if (!configuration.dryRun) {
            if (!sql.includes("INFORMATION_SCHEMA")) ran.push(sql);
            return failed(403, "accessDenied");
         }
         return Response.json({
            configuration,
            jobReference: { projectId: "p", jobId: "dry" },
            status: { state: "DONE" },
            statistics: {
               query: {
                  statementType: "SELECT",
                  schema: SCHEMA,
                  referencedTables: referenced(sql),
               },
            },
         });
      },
   });
   return {
      host: `http://127.0.0.1:${server.port}`,
      ran,
      stop: () => void server.stop(true),
   };
}
