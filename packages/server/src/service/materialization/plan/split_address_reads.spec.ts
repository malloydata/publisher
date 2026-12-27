// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two stored sources that compile to one SQL on one connection but differ in
 * text: two text addresses, two tables, one compiler key. Their tables hold
 * the same rows, so a downstream that reaches both builds, reading one of
 * them (the first by sourceID) in both places, whatever order its walk
 * reached them in; its `builtFrom` names the one it read.
 */

import { Manifest } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { builtFromOf } from "../run/build_upstreams";
import { upstreamsRead } from "../run/source_build";
import { fileForCompiler, pinBuild } from "../domain/build_resolution";
import type { ManifestEntry } from "../domain/types";
import { buildSQLOf, compilerBuildId } from "./addressing";

const packages = planPackages();

const SPLIT = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, 2 AS v")
#(materialize)
source: a is raw -> { select: k, v }
#(materialize)
source: b is raw -> { select: k, v } extend { primary_key: k }
`;

describe("a downstream over two tables of one compiler key", () => {
   it("plans a view over a join of both, never refused", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${SPLIT}source: j is a extend {
  join_one: b with k
  #(materialize) name="sh_v1"
  view: v1 is { group_by: k; aggregate: t is b.v.sum() }
}
`,
      });
      const v1 = Object.values(c.tables).find(
         (t) => t.source.name === "j__v1__view",
      ) as { overStoredBase?: { upstreamSourceIDs?: string[] } } | undefined;
      expect(
         v1?.overStoredBase?.upstreamSourceIDs?.map((id) => id.split("@")[0]),
      ).toEqual(["a", "b"]);
      expect(
         (c.annotationFindings ?? []).filter(
            (f) => f.refused?.reason === "upstream_table_unusable",
         ),
      ).toEqual([]);
   });

   it("builds a #(materialize) source over the join from neither table, and over one source from its own", async () => {
      const { c } = await packages.plan({
         "m.malloy": `${SPLIT}#(materialize)
source: jm is a extend { join_one: b with k }
`,
      });
      const byName = (n: string) =>
         Object.entries(c.tables).find(([, t]) => t.source.name === n)!;
      const [aID, a] = byName("a");
      const [bID, b] = byName("b");
      const [, jm] = byName("jm");
      const key = compilerBuildId(a.source, a.target);
      expect(compilerBuildId(b.source, b.target)).toBe(key);
      const aAddress = c.addresses?.[aID] as string;
      const bAddress = c.addresses?.[bID] as string;
      expect(aAddress).not.toBe(bAddress);
      const run = new Manifest();
      run.update(aAddress, { tableName: "tbl_a" });
      run.update(bAddress, { tableName: "tbl_b" });
      const facts = {
         addressBySourceId: { [aID]: aAddress, [bID]: bAddress },
         compilerKeyBySourceId: { [aID]: key, [bID]: key },
      };
      const read = (reached: string[]) => {
         const sql = buildSQLOf(
            jm.source,
            fileForCompiler(run.buildManifest, facts, new Set(reached)),
            jm.target,
         );
         // Provenance names the table read, and only it.
         const entry = (address: string, table: string) =>
            ({
               sourceEntityId: address,
               physicalTableName: table,
               connectionName: "duckdb",
            }) as ManifestEntry;
         const builtFrom = builtFromOf(
            sql,
            run.buildManifest,
            {
               [aAddress]: entry(aAddress, "tbl_a"),
               [bAddress]: entry(bAddress, "tbl_b"),
            },
            undefined,
         );
         return (builtFrom ?? []).map((r) => r.physicalTableName);
      };
      expect(read([aID, bID])).toEqual([]);
      expect(read([bID, aID])).toEqual([]);
      expect(read([aID])).toEqual(["tbl_a"]);
      expect(read([bID])).toEqual(["tbl_b"]);
   });

   it("counts a moved sibling as read only when the build reaches it alone", async () => {
      // The first sibling's table moved since its build, so its entry is
      // left out. A build that reaches both reads neither's table, so nothing
      // is refused. One that reaches only the first would read the moved one.
      const { c } = await packages.plan({
         "m.malloy": `${SPLIT}#(materialize)
source: jm is a extend { join_one: b with k }
`,
      });
      const byName = (n: string) =>
         Object.entries(c.tables).find(([, t]) => t.source.name === n)!;
      const [aID, a] = byName("a");
      const [bID] = byName("b");
      const [, jm] = byName("jm");
      const key = compilerBuildId(a.source, a.target);
      const address = {
         [aID]: c.addresses?.[aID] as string,
         [bID]: c.addresses?.[bID] as string,
      };
      const [firstID, otherID] = [aID, bID].sort();
      const full = new Manifest();
      full.update(address[aID], { tableName: "tbl_a" });
      full.update(address[bID], { tableName: "tbl_b" });
      const facts = {
         addressBySourceId: address,
         compilerKeyBySourceId: { [aID]: key, [bID]: key },
      };
      const moved = new Map([
         [address[firstID], { name: firstID.split("@")[0] }],
      ]) as never;
      // `entries` are the siblings the build's pin binds; the other is
      // refused (its table is in a storage destination) and the moved one
      // is refused as moved.
      const readWith = (entries: string[], reached: string[]) => {
         const pin = pinBuild(
            Object.fromEntries(
               [aID, bID].map((id) => [
                  address[id],
                  id === firstID || entries.includes(id)
                     ? { connectionName: "duckdb" }
                     : {
                          connectionName: "duckdb",
                          storageDestinationName: "d",
                       },
               ]),
            ),
            facts,
            moved,
         );
         return upstreamsRead(
            jm.source,
            full.buildManifest,
            pin,
            new Set(reached),
            moved,
         );
      };
      expect([...readWith([otherID], [aID, bID]).keys()]).toEqual([]);
      expect([...readWith([], [aID, bID]).keys()]).toEqual([]);
      expect([...readWith([otherID], [otherID]).keys()]).toEqual([]);
      expect([...readWith([otherID], [firstID]).keys()]).toEqual([
         address[firstID],
      ]);
   });
});
