// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query metadata a build's statements and a run's own statements carry:
 * a connection's two metadata layers under the run's context. Each
 * warehouse's tagging grammar is its passthrough build's
 * (passthrough/bigquery.ts, passthrough/snowflake.ts).
 */

import { errorCodeOf } from "../../../error_code";
import type { components } from "../../../api";
import { logger } from "../../../logger";
import {
   MAX_PROPERTIES,
   MAX_SERIALIZED_LENGTH,
   mergeQueryMetadata,
   type QueryContext,
   type QueryMetadata,
} from "../../connections/query_metadata";
import type { BuildEnvironment } from "./build_upstreams";
import { capabilitiesOf } from "../domain/dialect";

/**
 * What a build needs to tag its statements: the package-level metadata layer
 * and the run's context. Constant for the run; a source adds only its name.
 */
export interface BuildQueryMetadata {
   packageMaterialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null;
   context: QueryContext;
   /**
    * The run's own id (its record's, never a caller's `runContext.runId`),
    * which its build statements carry as {@link PUBLISHER_RUN_PROPERTY}
    * whatever `query.metadataEnabled` says.
    */
   publisherRunId?: string;
}

/**
 * The tag every build statement carries on a warehouse with a native
 * per-statement tag, naming the run it belongs to, so an operator (or a
 * later boot) can find a statement a dead process left running: a BigQuery
 * job label (`INFORMATION_SCHEMA.JOBS`), a Snowflake `QUERY_TAG`
 * (`QUERY_HISTORY`). Always on, unlike the opt-in query metadata, since it
 * touches no statement's text. A Postgres build session carries the run in
 * its `application_name` instead (the build scope's path).
 */
export const PUBLISHER_RUN_PROPERTY = "publisher_run";

/**
 * `metadata` with {@link PUBLISHER_RUN_PROPERTY} naming `runId`, for a
 * statement in `dialect` when its connector tags natively
 * (`nativeQueryTag`); as it is otherwise. A bag already at its cap is left
 * as it is: it carries the same id as `run_id`.
 */
export function withPublisherRun(
   metadata: QueryMetadata | undefined,
   dialect: string | undefined,
   runId: string | undefined,
): QueryMetadata | undefined {
   if (!runId || !capabilitiesOf(dialect).nativeQueryTag) return metadata;
   const tagged: QueryMetadata = {
      ...(metadata ?? {}),
      [PUBLISHER_RUN_PROPERTY]: runId,
   };
   if (
      Object.keys(tagged).length > MAX_PROPERTIES ||
      JSON.stringify(tagged).length > MAX_SERIALIZED_LENGTH
   ) {
      return metadata;
   }
   return tagged;
}

/**
 * A connection's two metadata layers: the overridable default and the
 * deployment-enforced properties. Fails open: an unreadable connection costs
 * the tags, never the statement.
 */
export function connectionMetadataLayers(
   environment: Pick<BuildEnvironment, "getApiConnection">,
   connectionName: string,
): { default: QueryMetadata | null; enforced: QueryMetadata | null } {
   try {
      const connection = environment.getApiConnection(connectionName);
      return {
         default: connection?.queryMetadata ?? null,
         enforced: connection?.queryMetadataEnforced ?? null,
      };
   } catch (error) {
      // Logged because the lost enforced layer has no metric behind it.
      logger.debug("No query-metadata layers for connection", {
         connectionName,
         code: errorCodeOf(error),
      });
      return { default: null, enforced: null };
   }
}

/**
 * The query metadata a run's own statement on `connectionName` carries (an
 * ownership probe, a mark, a drop): the connection's layers under the run's
 * context. Fails open, as a build's does.
 */
export function statementRunOptions(
   environment: BuildEnvironment,
   connectionName: string,
   context: QueryContext,
): { queryMetadata?: QueryMetadata } {
   const layers = connectionMetadataLayers(environment, connectionName);
   const resolved = mergeQueryMetadata({
      connection: layers.default,
      enforced: layers.enforced,
      context,
   });
   return resolved.metadata ? { queryMetadata: resolved.metadata } : {};
}
