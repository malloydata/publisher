// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * rollup_stage_zone on a Postgres warehouse, through the real build and
 * bind: a rollup over a base whose query stage truncates in Los Angeles,
 * built in Postgres. The rollup serves reads of those truncations with no
 * zone. Every read equals live as strings.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   type Answer,
   openPostgresWarehouse,
   POSTGRES_URL,
   type PostgresWarehouse,
} from "./postgres_warehouse";
import {
   READ_ZONES,
   STAGE_ZONE_QUERIES,
   STAGE_ZONE_SEED,
   stageZoneModel,
   UNZONED_READS,
} from "./rollup_stage_zone_shapes";

setDefaultTimeout(600_000);

const CASES = READ_ZONES.flatMap(([zoneName, z]) => [
   ...STAGE_ZONE_QUERIES.map(([name, q]) => ({
      name: `${name}, ${zoneName}`,
      query: q(z),
      readsTruncation: true,
   })),
   ...UNZONED_READS.map(([name, q]) => ({
      name: `${name}, ${zoneName}`,
      query: q(z),
      readsTruncation: false,
   })),
]);

describe.skipIf(!POSTGRES_URL)(
   "a rollup over a base whose query stage sets the zone, on Postgres",
   () => {
      let warehouse: PostgresWarehouse;
      let restore = () => {};
      const live: Record<string, Answer> = {};
      const served: Record<string, Answer> = {};

      beforeAll(async () => {
         restore = installSettings({
            env: {},
         }).restore;
         warehouse = await openPostgresWarehouse(
            "rsz",
            { "m.malloy": stageZoneModel("warehouse.table('public.ev')") },
            STAGE_ZONE_SEED,
         );
         for (const c of CASES) {
            live[c.name] = await warehouse.ask("m.malloy", c.query);
         }
         await warehouse.build();
         for (const c of CASES) {
            served[c.name] = await warehouse.ask("m.malloy", c.query);
         }
      });
      afterAll(async () => {
         await warehouse?.close();
         restore();
      });

      for (const c of CASES) {
         // The rollup returns the stored truncation as it is (a zoned
         // query is declined by the caller-zone rule).
         const fromRollup =
            !c.readsTruncation || !c.query.includes("timezone:");
         it(`${c.name}: equal to live, ${fromRollup ? "" : "not "}read from the rollup`, () => {
            expect(served[c.name].rows).toEqual(live[c.name].rows);
            if (fromRollup) expect(served[c.name].kind).toBe("rollup");
            else expect(served[c.name].kind).not.toBe("rollup");
         });
      }
   },
);
