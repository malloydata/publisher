// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Part A1 of `BuildPlan.indexes`: recording Malloy's own manifest lookups.
 *
 * Pins the Malloy behaviours the recording rests on, so an upgrade that
 * changes one fails here rather than turning every index's upstreams into a
 * silent `[]`:
 *
 * - the lookup is a plain read of `buildManifest.entries[buildId]`, made for
 *   every persistent struct the SQL emits, transitively, when it misses;
 * - the runtime's materializer drops an empty non-strict manifest, and
 *   refuses a non-empty one on a model without `##! experimental.persistence`,
 *   which is why the recording calls `PreparedQuery.getPreparedResult`
 *   directly;
 * - `#@ persist` marks a struct persistent at define time, without the flag,
 *   so a model without it is still recorded.
 *
 * And that a recorded ID is the build ID the plan files the table under.
 */
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { FixedConnectionMap, ModelDef } from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import {
   duckdbTestConnections,
   loadTestRuntime,
} from "../../test_helpers/incremental_test_harness";
import {
   compilerBuildId,
   plannedSources,
} from "../materialization/plan/build_plan";
import { persistDigests, recordBuildIds } from "./index_reach_record";

let connections: FixedConnectionMap;
let duckdb: DuckDBConnection;
let digests: Record<string, string>;

beforeAll(async () => {
   ({ duckdb, connections } = duckdbTestConnections());
   digests = { duckdb: await duckdb.getDigest() };
});

const ROWS = `duckdb.sql("""SELECT * FROM (VALUES (10, 'A'), (20, 'B')) AS t(amount, category)""")`;

/** `base` persisted; `daily` persisted over it; `live` an extension of `daily`. */
const BODY = `#@ persist
source: base is ${ROWS} -> { select: * }

#@ persist
source: daily is base -> {
  group_by: category
  aggregate: total is amount.sum()
}

source: live is daily extend {
  dimension: label is concat('c-', category)
}
`;

const QUERY =
   "run: live -> { group_by: value is label; aggregate: weight is count() }";

async function prepared(model: string, query = QUERY) {
   const { materializer } = loadTestRuntime(connections, model);
   const loadedQuery = materializer.loadQuery(query);
   return { loadedQuery, preparedQuery: await loadedQuery.getPreparedQuery() };
}

/** The persisted sources' build IDs, as the plan files their tables. */
async function plannedIds(model: string): Promise<Record<string, string>> {
   const { runtime, materializer } = loadTestRuntime(connections, model);
   const targets = await runtime.getBuildTargets(await materializer.getModel());
   const ids: Record<string, string> = {};
   for (const source of plannedSources(targets)) {
      ids[source.name] = compilerBuildId(source);
   }
   return ids;
}

describe("recording Malloy's manifest lookups (A1)", () => {
   it("records every persistent struct the SQL emits, transitively, and leaves the SQL unchanged", async () => {
      const model = `##! experimental.persistence\n${BODY}`;
      const { preparedQuery } = await prepared(model);
      const before = preparedQuery.preparedResult.sql;
      const recorded = recordBuildIds(preparedQuery, digests);
      const planned = await plannedIds(model);
      // `daily` and the `base` its SQL reads: an all-miss lookup descends.
      expect(recorded).toEqual({
         buildIds: [planned.base, planned.daily].sort(),
      });
      // A recorded ID is the build ID the plan files the table under.
      expect(planned.daily).toBeString();
      expect(preparedQuery.preparedResult.sql).toBe(before);
   });

   it("records a model WITHOUT the persistence flag: #@ persist marks the struct persistent at define time", async () => {
      const { preparedQuery } = await prepared(BODY);
      // The precondition, asserted first so a Malloy that gated `persistent`
      // on the flag fails here rather than passing on an empty record.
      const modelDef = preparedQuery._modelDef as ModelDef;
      expect(
         (modelDef.contents.daily as { persistent?: boolean }).persistent,
      ).toBe(true);
      const recorded = recordBuildIds(preparedQuery, digests);
      expect("buildIds" in recorded && recorded.buildIds.length).toBe(2);
   });

   it("is why the direct call is load-bearing: the materializer drops an empty manifest, and refuses one on a model without the flag", async () => {
      const asked: string[] = [];
      const entries = new Proxy({} as Record<string, never>, {
         get(_t, key) {
            if (typeof key === "string") asked.push(key);
            return undefined;
         },
      });
      // With the flag, through the materializer: the manifest has no keys,
      // so the runtime drops it and Malloy looks nothing up.
      const flagged = await prepared(`##! experimental.persistence\n${BODY}`);
      await flagged.loadedQuery.getSQL({
         buildManifest: { entries, strict: false },
      });
      expect(asked).toEqual([]);
      // Without the flag, a manifest with an entry is refused outright.
      const unflagged = await prepared(BODY);
      await expect(
         unflagged.loadedQuery.getSQL({
            buildManifest: {
               entries: { x: { tableName: "t" } },
               strict: false,
            },
         }),
      ).rejects.toThrow(/experimental\.persistence/);
      // The direct call records both.
      expect(recordBuildIds(unflagged.preparedQuery, digests)).toMatchObject({
         buildIds: expect.any(Array),
      });
      expect(
         (
            recordBuildIds(unflagged.preparedQuery, digests) as {
               buildIds: string[];
            }
         ).buildIds,
      ).toHaveLength(2);
   });

   it("records nothing for a struct whose connection has no digest, which A2 must catch", async () => {
      const { preparedQuery } = await prepared(BODY);
      expect(recordBuildIds(preparedQuery, {})).toEqual({ buildIds: [] });
   });

   it("records [] for a query that reads no persistent struct", async () => {
      const { preparedQuery } = await prepared(
         `source: plain is ${ROWS}`,
         "run: plain -> { group_by: value is category; aggregate: weight is count() }",
      );
      expect(recordBuildIds(preparedQuery, digests)).toEqual({ buildIds: [] });
   });

   it("reads the digest of every connection a persistent struct builds on, once", async () => {
      const { preparedQuery } = await prepared(BODY);
      const read = await persistDigests(
         preparedQuery._modelDef as ModelDef,
         connections,
      );
      expect(read).toEqual({ digests: { duckdb: digests.duckdb } });
   });

   it("is unknown when a connection's digest cannot be read", async () => {
      const { preparedQuery } = await prepared(BODY);
      const read = await persistDigests(
         preparedQuery._modelDef as ModelDef,
         {
            lookupConnection: () => Promise.reject(new Error("gone")),
         } as never,
      );
      expect(read).toEqual({ unknown: "digest_missing" });
   });
});
