// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Address stability for the covered_through ledger, against the real compiler.
//
// The ledger is keyed by a source's CONTENT ADDRESS (its text address,
// plan/text_addresses.ts, as its package's plan computes it), and
// every incremental guarantee rests on that key behaving in exactly two ways:
//
//   - It must NOT move between a seed and the deltas that follow it. If it did,
//     each run would look up a boundary that isn't there, seed again, and never
//     advance — the table rebuilt forever while the logs claim incremental.
//   - It MUST move when the source's computation changes. If it didn't, a delta
//     would be applied into a table built from different SQL, silently mixing
//     two definitions' rows in one table.
//
// The address hashes the source's text, never the SQL a delta derives from, so
// a range never reaches it; these tests build real deltas at real ranges and
// assert the address does not budge, and that a declaration's keys (which say
// how to refresh, not what the table holds) leave it alone.
//
// Same real-compile harness as incremental_compiler_contract.spec.ts (in-memory
// DuckDB is the compile target only; the delta is never run here).
import type { FixedConnectionMap, PersistSource } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   textAddressesOf,
   textAddressPackages,
} from "../test_helpers/text_address_packages";
import {
   deltaSelect,
   type WatermarkBound,
} from "./materialization/run/incremental_apply";
import {
   compilePersistSources,
   duckdbTestConnections,
} from "../test_helpers/incremental_test_harness";

let connections: FixedConnectionMap;
const packages = textAddressPackages();
afterAll(() => packages.cleanup());

beforeAll(() => {
   ({ connections } = duckdbTestConnections());
});

async function compile(
   model: string,
): Promise<{ sources: Record<string, PersistSource> }> {
   return compilePersistSources(connections, model);
}

const RAW = `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT 1 AS amount, DATE '2024-01-01' AS order_date, 'US' AS region
""")
`;

const MODEL =
   `${RAW}#@ persist name="t" refresh="incremental" watermark="order_date"\n` +
   `source: mz is raw -> {
  group_by: order_date, region
  aggregate: revenue is amount.sum()
}`;

function date(value: string): WatermarkBound {
   return { malloyType: "date", value };
}

/** The address the ledger would be keyed by, for source `mz` of `model`. */
async function address(model: string): Promise<string> {
   const addresses = await textAddressesOf(
      await packages.create({ "m.malloy": model }),
   );
   return addresses.mz;
}

describe("incremental refresh: content-address stability", () => {
   it("survives a seed and two deltas at different ranges", async () => {
      // The whole lifecycle in one compile session: address it as the seed
      // would, build two deltas at different ranges as two later runs would,
      // then address it again. The ledger key must be byte-identical throughout.
      const { sources } = await compile(MODEL);
      const seedAddress = await address(MODEL);

      const deltaFor = (start: WatermarkBound, end: WatermarkBound) =>
         deltaSelect({
            dialect: "duckdb",
            // The seed's own SQL.
            sourceSQL: sources.mz.getSQL({ buildManifest: { entries: {} } }),
            watermarkName: "order_date",
            start,
            end,
         });

      const first = deltaFor(date("2024-01-01"), date("2024-02-01"));
      expect(await address(MODEL)).toBe(seedAddress);

      const second = deltaFor(date("2024-02-01"), date("2024-03-01"));
      expect(await address(MODEL)).toBe(seedAddress);

      // Not vacuous: the ranges did reach the delta SQL, they just did not reach
      // the address.
      expect(first).not.toBe(second);
      expect(first).toContain("2024-01-01");
      expect(second).toContain("2024-02-01");
   });

   it("is identical across a fresh compile of the same model", async () => {
      // A delta run after a restart is a NEW compile of the same text; it has to
      // land on the boundary the previous process recorded.
      expect(await address(MODEL)).toBe(await address(MODEL));
   });

   it("does not move when only the declaration changes", async () => {
      // Adopting incremental refresh — or tightening it with a merge key — must
      // not orphan the table that is already built.
      const full = await address(MODEL.replace(' refresh="incremental"', ""));
      const incremental = await address(MODEL);
      const keyed = await address(
         MODEL.replace(
            'watermark="order_date"',
            'watermark="order_date" merge_key="region"',
         ),
      );
      expect(incremental).toBe(full);
      expect(keyed).toBe(full);
   });

   it("MOVES when the source's computation changes", async () => {
      // The complement, and the reason the address is a content address: a model
      // edit must re-seed rather than apply a delta into a table built from
      // different SQL.
      const base = await address(MODEL);
      const extraColumn = await address(
         MODEL.replace(
            "aggregate: revenue",
            "aggregate: orders is count()\n  aggregate: revenue",
         ),
      );
      const filtered = await address(
         MODEL.replace(
            "group_by: order_date, region",
            "where: region = 'US'\n  group_by: order_date, region",
         ),
      );
      expect(extraColumn).not.toBe(base);
      expect(filtered).not.toBe(base);
   });
});
