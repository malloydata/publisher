// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A generation read from an origin with no passthrough (extract_build.ts):
 * the origin runs the read through its Malloy connection, and the rows are
 * staged and loaded into the destination under their described types
 * (extracts/staged_origin_read.ts).
 *
 * The column types are described again at build, from the origin itself,
 * so the copy holds what the origin holds now. A column the origin no
 * longer describes as a type an extract holds fails the build, changing
 * nothing that serves. Collations are the load's to judge (every column is
 * read here as acknowledged), since the copy keeps none.
 *
 * A full generation is staged before the destination's transaction opens;
 * an incremental one stages its delta inside it, once the mark is read.
 * The check columns of the origin's read (extract_origin_read.ts) are
 * staged with the rows, read by {@link refuseOnFindings} in the
 * transaction, and dropped before it commits.
 */

import type { Connection } from "@malloydata/malloy";
import type { QueryMetadata } from "../../query_metadata";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import {
   stageOriginRead,
   StagedReadShortError,
   StagedValueNotUnicodeError,
   stagingDirectory,
   type OriginRowStream,
   type StagedOrigin,
} from "../../extracts/staged_origin_read";
import { quoteIdentifier } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import { subselectFor } from "../subselect";
import {
   extractTargetFormOf,
   type ExtractBuildOrder,
} from "../domain/extract_generation";
import type { OriginDescribe } from "../host";
import { ExtractBuildRefusedError } from "./extract_build_errors";
import {
   claimGeneration,
   confirmedApart,
   quoted,
   rowCountOf,
   settleCommit,
   type Site,
} from "./extract_catalog";
import {
   commitDelta,
   confirmDelta,
   type GenerationWritten,
} from "./extract_delta";
import {
   addedColumns,
   originReadFor,
   refuseReservedOutputs,
   refuseOnFindings,
   type ExtractOriginRead,
   type ExtractOriginReads,
} from "./extract_origin_read";
import {
   createTableAndDescribe,
   destinationAllowlist,
   lockDownDestinationSession,
   withDestinationSession,
} from "./materialization_build_session";

/** `order`'s generation, read from `origin` (connection type `type`) and staged. */
export async function buildStagedGeneration(
   order: ExtractBuildOrder,
   site: Site,
   origin: StagedOrigin,
   type: string,
   nonce: string,
   describe: OriginDescribe,
   options: {
      signal?: AbortSignal;
      /** The query metadata each origin read carries (extract_build.ts). */
      queryMetadata?: QueryMetadata;
      originReads?: ExtractOriginReads;
      /** Test seam: the registered row streamers. */
      originStreams?: ReadonlyMap<string, OriginRowStream>;
   } = {},
): Promise<GenerationWritten> {
   const { planned } = order;
   const described = await describedColumns(order, origin.connection, describe);
   const read = originReadFor(type, planned, options.originReads, described);
   const columns = [
      ...described.map((c) => ({ name: c.name, type: c.duckdbType! })),
      ...read.checks.map((name) => ({ name, type: "BIGINT" })),
      ...Object.values(read.witnesses ?? {}).map((name) => ({
         name,
         type: "VARCHAR",
      })),
   ];
   const staging = await stagingDirectory();
   const stage = (sql: string) =>
      stageOriginRead(origin, sql, columns, staging.dir, {
         subselect: subselectFor(order.planned.originDialect),
         ...(options.signal ? { signal: options.signal } : {}),
         ...(options.queryMetadata
            ? { queryMetadata: options.queryMetadata }
            : {}),
         ...(options.originStreams ? { streams: options.originStreams } : {}),
      }).catch((error: unknown) => {
         // The stream, not the data, ended early: a retry is not the fix.
         throw error instanceof StagedReadShortError ||
            error instanceof StagedValueNotUnicodeError
            ? new ExtractBuildRefusedError(error.message)
            : error;
      });
   const onSession = <T>(fn: Parameters<typeof withDestinationSession<T>>[2]) =>
      withDestinationSession<T>(
         site,
         {
            purpose: "extract_build",
            build: true,
            signal: options.signal,
            lockdown: "caller",
         },
         async (session) => {
            await lockDownDestinationSession(session, [
               ...destinationAllowlist(site),
               staging.dir,
            ]);
            return fn(session);
         },
      );
   try {
      if (order.mode === "incremental") {
         const committed = await onSession((session) =>
            commitDelta(
               order,
               site,
               session,
               planned.sql,
               read,
               async (deltaSQL) => (await stage(deltaSQL)).select,
               nonce,
            ),
         );
         return await confirmDelta(site, order, committed);
      }
      const { select } = await stage(read.wrap(planned.sql));
      const schema = await onSession((session) =>
         writeFull(order, site, session, select, read, nonce),
      );
      return {
         ...(await confirmedApart(site, order, (session, snapshot) =>
            rowCountOf(session, site, order, snapshot),
         )),
         schema,
      };
   } finally {
      await staging.remove();
   }
}

/**
 * A full generation from the staged rows `select` reads, written once: its
 * columns, less the read's checks. {@link buildStagedGeneration} confirms
 * it once the session is done.
 */
async function writeFull(
   order: ExtractBuildOrder,
   site: Site,
   session: Parameters<typeof createTableAndDescribe>[0],
   select: string,
   read: ExtractOriginRead,
   nonce: string,
): Promise<{ name: string; type: string }[]> {
   const target = quoted(site.destinationName, site.schema, order.table);
   const checks = new Set(addedColumns(read));
   const state = { claimed: false, committed: false };
   const schema = await createTableAndDescribe(session, target, select, {
      writeOnce: true,
      beforeCommit: async () => {
         // In the transaction: a finding rolls the table back.
         await refuseOnFindings(session, target, read);
         for (const added of addedColumns(read)) {
            await session.runSQL(
               `ALTER TABLE ${target} DROP COLUMN ${quoteIdentifier(added, STORAGE_DIALECT)}`,
            );
         }
         await claimGeneration(
            session,
            site,
            order.planned.address,
            order.generation,
            nonce,
            order.planned.decision,
         );
         state.claimed = true;
      },
      afterCommit: () => {
         state.committed = true;
      },
   }).catch(async (error: unknown) => {
      await settleCommit(error, order, site, nonce, state);
      return [];
   });
   return schema.flatMap((c) =>
      c.name && c.type && !checks.has(c.name)
         ? [{ name: c.name, type: c.type }]
         : [],
   );
}

/**
 * Each output column of `order`'s query as `origin` describes it now, each
 * with the DuckDB type that holds it; a column with none fails the build.
 */
export async function describedColumns(
   order: ExtractBuildOrder,
   origin: Connection,
   describe: OriginDescribe,
): Promise<ExtractDescribedColumn[]> {
   const { planned } = order;
   const described = await describe(origin, planned.sql, {
      file: planned.modelPath,
      target: extractTargetFormOf(planned),
      exactCompare: planned.columns.map((c) => c.name),
   });
   // The copy's columns are named case-insensitively, as DuckDB names them.
   const seen = new Map<string, string>();
   for (const c of described.columns) {
      const other = seen.get(c.name.toLowerCase());
      if (other !== undefined) {
         throw new ExtractBuildRefusedError(
            `its query outputs ${other === c.name ? `${c.name} twice` : `${other} and ${c.name}`}, which the copy cannot hold as two columns: DuckDB names columns case-insensitively. Give each output a name of its own`,
         );
      }
      seen.set(c.name.toLowerCase(), c.name);
   }
   // The read adds columns of its own (its total, each check and witness).
   refuseReservedOutputs(described.columns.map((c) => c.name));
   const out: ExtractDescribedColumn[] = [];
   for (const c of described.columns) {
      if (c.duckdbType === undefined) {
         const finding = described.findings.find(
            (f) =>
               f.location.column === c.name ||
               f.location.column?.startsWith(`${c.name}.`) ||
               f.location.column?.startsWith(`${c.name}[`),
         );
         throw new ExtractBuildRefusedError(
            `its origin ${planned.originConnection} no longer describes ${c.name} as a type an extract holds${finding ? ` (${finding.code})` : ""}`,
         );
      }
      out.push(c);
   }
   if (out.length === 0) {
      const [finding] = described.findings;
      throw new ExtractBuildRefusedError(
         `its origin ${planned.originConnection} did not describe its query${finding ? ` (${finding.code}: ${finding.message})` : ""}`,
      );
   }
   return out;
}
