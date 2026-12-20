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
import { movedUpstreamsRead } from "../run/source_build";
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

   it("builds a #(materialize) source over the join from one table, deterministically", async () => {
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
      const first = [aID, bID].sort()[0] === aID ? "tbl_a" : "tbl_b";
      const other = first === "tbl_a" ? "tbl_b" : "tbl_a";
      for (const reached of [new Set([aID, bID]), new Set([bID, aID])]) {
         const manifest = fileForCompiler(run.buildManifest, facts, reached);
         const sql = buildSQLOf(jm.source, manifest, jm.target);
         expect(sql).toContain(first);
         expect(sql).not.toContain(other);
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
         expect(builtFrom?.map((r) => r.physicalTableName)).toEqual([first]);
      }
   });

   it("reads the included table when the first sibling is excluded, and the full render agrees", async () => {
      // A build excludes the first sibling's entry (its table is in a
      // storage destination, say): the build reads the other. Its stored
      // upstream check renders over the full manifest, preferring what the
      // build's own manifest holds, so both renders read the same table and
      // nothing reads as inlined.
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
      const address = { [aID]: c.addresses?.[aID], [bID]: c.addresses?.[bID] };
      const [firstID, otherID] = [aID, bID].sort();
      const table = (id: string) => (id === aID ? "tbl_a" : "tbl_b");
      const full = new Manifest();
      full.update(address[aID] as string, { tableName: "tbl_a" });
      full.update(address[bID] as string, { tableName: "tbl_b" });
      const reduced = new Manifest();
      reduced.update(address[otherID] as string, {
         tableName: table(otherID),
      });
      const facts = {
         addressBySourceId: address as Record<string, string>,
         compilerKeyBySourceId: { [aID]: key, [bID]: key },
      };
      const reached = new Set([aID, bID]);
      const build = buildSQLOf(
         jm.source,
         fileForCompiler(reduced.buildManifest, facts, reached),
         jm.target,
      );
      expect(build).toContain(table(otherID));
      expect(build).not.toContain(table(firstID));
      const compared = buildSQLOf(
         jm.source,
         fileForCompiler(
            full.buildManifest,
            facts,
            reached,
            new Set(Object.keys(reduced.buildManifest.entries)),
         ),
         jm.target,
      );
      expect(compared).toBe(build);
      // Unpreferred, the full render reads the excluded first sibling.
      expect(
         buildSQLOf(
            jm.source,
            fileForCompiler(full.buildManifest, facts, reached),
            jm.target,
         ),
      ).toContain(table(firstID));
   });

   it("counts a moved sibling as read only when the build would read its table", async () => {
      // The first sibling's table moved since its build, so its entry is
      // left out; the build reads the other sibling's table for the shared
      // key, and the moved one is not read, so nothing is refused. With no
      // sibling to read instead, the moved table is the one read.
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
      const reached = new Set([aID, bID]);
      const moved = new Map([
         [address[firstID], { name: firstID.split("@")[0] }],
      ]) as never;
      // `entries` are the siblings the build's pin binds; the other is
      // refused (its table is in a storage destination) and the moved one
      // is refused as moved.
      const readWith = (entries: string[]) => {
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
         return movedUpstreamsRead(
            jm.source,
            full.buildManifest,
            pin,
            reached,
            moved,
         );
      };
      expect([...readWith([otherID]).keys()]).toEqual([]);
      expect([...readWith([]).keys()]).toEqual([address[firstID]]);
   });
});
