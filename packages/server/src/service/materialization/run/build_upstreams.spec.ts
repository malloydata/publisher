// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Manifest } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import type { ManifestEntry } from "../domain/types";
import {
   builtFromOf,
   chainedPlanFacts,
   manifestExcludingStorage,
   strictMissSourceId,
   upstreamReuseFromManifest,
} from "./build_upstreams";
import { persistedReach } from "./source_build";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { buildSQLOf, compilerBuildId } from "../plan/addressing";
import {
   fileForCompiler,
   resolveUpstream,
   unusableEntryDetail,
   type UpstreamFacts,
} from "../domain/build_resolution";

/** Whether a build's pin binds the entry (`resolveUpstream`). */
function upstreamEntryIsCurrent(
   address: string,
   entry: Parameters<typeof resolveUpstream>[1],
   facts: UpstreamFacts,
): boolean {
   return resolveUpstream(address, entry, facts).state === "bind";
}

/** Why a build does not use the entry, as its pin resolves it. */
function wrongTierDetail(
   name: string,
   address: string,
   entry: Parameters<typeof resolveUpstream>[1],
   facts: UpstreamFacts,
): string {
   return unusableEntryDetail(
      name,
      address,
      entry,
      resolveUpstream(address, entry, facts),
      facts,
   );
}
import { redactConnectionSecrets } from "./connection_redaction";
import { stagingSuffix } from "./build_table_names";
import { tallySources } from "./run_telemetry";

/**
 * The pure helpers behind a materialization run (build_upstreams.ts),
 * tested directly: secret redaction, staging names, manifest filtering and
 * upstream-reuse reporting, tallies, and the strict-miss reader.
 */

describe("redactConnectionSecrets", () => {
   it("strips credential values but keeps the message legible", () => {
      const source = {
         name: "orders_pg",
         type: "postgres",
         postgresConnection: {
            host: "db.internal",
            userName: "svc",
            password: "sup3r-secret-pw",
         },
      };
      const msg =
         "IO Error: could not connect password=sup3r-secret-pw to db.internal";
      const out = redactConnectionSecrets(msg, source);
      expect(out).not.toContain("sup3r-secret-pw");
      expect(out).toContain("could not connect");
      expect(out).toContain("db.internal"); // host isn't a secret — stays
   });

   it("passes a credential-free error (e.g. schema not found) through verbatim", () => {
      const source = {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            catalog: { postgresConnection: { password: "catpw123" } },
         },
      };
      const msg =
         "Catalog Error: Schema 'analytics' not found in DuckLake 'lake'";
      expect(redactConnectionSecrets(msg, source)).toBe(msg);
   });

   it("redacts a secret in its SQL-escaped form (single quotes doubled)", () => {
      // A DuckDB error echoes the offending statement, in which a secret with a
      // single quote appears escaped (`'` -> `''`), so the raw value won't match.
      const source = {
         name: "pg",
         type: "postgres",
         postgresConnection: { password: "pa'ss'word" },
      };
      const msg =
         "Parser Error: syntax error near 'password=pa''ss''word host=h'";
      const out = redactConnectionSecrets(msg, source);
      expect(out).not.toContain("pa''ss''word");
      expect(out).toContain("***");
   });

   it("still redacts when the connection graph contains a cycle", () => {
      // The callers pass a LIVE connection, whose driver/pool internals can hold
      // a back-reference. An unguarded walk recurses until the stack is
      // exhausted, and the resulting RangeError replaces the build error being
      // redacted -- so every failure on such a connection reports only
      // "Maximum call stack size exceeded".
      const source: Record<string, unknown> = {
         name: "sf",
         type: "snowflake",
         snowflakeConnection: { password: "sup3rsecret" },
      };
      source.pool = { owner: source };

      const out = redactConnectionSecrets(
         "Object 'x' already exists (password=sup3rsecret)",
         source,
      );
      expect(out).not.toContain("sup3rsecret");
      expect(out).toContain("***");
      expect(out).toContain("already exists");
   });
});

describe("stagingSuffix", () => {
   it("derives a short, stable suffix from the sourceEntityId", () => {
      expect(stagingSuffix("abcdef1234567890")).toBe("_abcdef123456");
   });
});

describe("manifestExcludingStorage (an entry in a storage destination)", () => {
   it("drops storage entries, keeps database entries with the manifest's quoting, preserves strict", () => {
      // The source manifest is already dialect-quoted by the seed loop (#904);
      // manifestExcludingStorage reuses that quoting for the kept entries.
      const manifest = new Manifest();
      manifest.strict = true;
      manifest.update("wh_up", { tableName: '"wh_up_v1"' });
      manifest.update("lake_up", { tableName: '"lake"."lake_up__mabc"' });
      const built: Record<string, unknown> = {
         wh_up: {
            sourceEntityId: "wh_up",
            physicalTableName: "wh_up_v1",
            connectionName: "duckdb",
            // no storageDestinationName -> database, keep it
         },
         lake_up: {
            sourceEntityId: "lake_up",
            physicalTableName: "lake_up__mabc",
            connectionName: "wh",
            storageDestinationName: "lake", // storage -> exclude it
         },
      };
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const reduced = manifestExcludingStorage(manifest, built as any) as any;
      expect(Object.keys(reduced.entries)).toEqual(["wh_up"]);
      // Kept with the manifest's dialect-quoted name, not the raw physical name.
      expect(reduced.entries.wh_up.tableName).toBe('"wh_up_v1"');
      expect(reduced.entries.lake_up).toBeUndefined();
      expect(reduced.strict).toBe(true);
   });
});

// An entry that names a storage destination keeps its source's content
// address but is no table a warehouse build reads.
describe("upstreamEntryIsCurrent", () => {
   const facts = {
      namesByAddress: { up: ["up"], co: ["co"] },
      connectionsByAddress: { up: ["duckdb"], co: ["duckdb"] },
   };
   it("keeps a warehouse entry for an address the plan knows", () => {
      expect(upstreamEntryIsCurrent("co", {}, facts)).toBe(true);
      expect(
         upstreamEntryIsCurrent("co", { connectionName: "duckdb" }, facts),
      ).toBe(true);
   });
   it("rejects an entry in a storage destination", () => {
      expect(
         upstreamEntryIsCurrent(
            "up",
            { storageDestinationName: "lake" },
            facts,
         ),
      ).toBe(false);
   });
   it("rejects an extract's entry, which names its destination", () => {
      expect(upstreamEntryIsCurrent("up", { destination: "lake" }, facts)).toBe(
         false,
      );
   });
   it("rejects an entry built on a connection none of the address's sources is on", () => {
      expect(
         upstreamEntryIsCurrent("co", { connectionName: "other" }, facts),
      ).toBe(false);
   });
   it("keeps every warehouse entry the plan does not know, never a destination's", () => {
      expect(upstreamEntryIsCurrent("unknown", {}, facts)).toBe(true);
      expect(
         upstreamEntryIsCurrent("up", { connectionName: "other" }, {}),
      ).toBe(true);
      // A destination's table is no warehouse build's, known or not: the
      // build manifest has always left it out.
      expect(
         upstreamEntryIsCurrent(
            "unknown",
            { storageDestinationName: "lake" },
            facts,
         ),
      ).toBe(false);
   });
   it("drops an entry on another connection from the warehouse manifest", () => {
      const manifest = new Manifest();
      manifest.update("up", { tableName: '"up__g004"' });
      manifest.update("co", { tableName: '"co_v1"' });
      const built: Record<string, ManifestEntry> = {
         up: {
            sourceEntityId: "up",
            physicalTableName: "up__g004",
            connectionName: "other",
         },
         co: {
            sourceEntityId: "co",
            physicalTableName: "co_v1",
            connectionName: "duckdb",
         },
      };
      const reduced = manifestExcludingStorage(manifest, built, facts);
      expect(Object.keys(reduced.entries)).toEqual(["co"]);
      // Without plan facts, every warehouse entry is kept.
      const legacy = manifestExcludingStorage(manifest, built);
      expect(Object.keys(legacy.entries).sort()).toEqual(["co", "up"]);
   });
});

describe("tallySources", () => {
   it("counts a failed source as failed, never as built", () => {
      // The counts are what an operator sees; the reason only exists inside the
      // manifest. A run that lost a source and still reported every source built
      // would leave the failure invisible outside the manifest JSON.
      const tally = tallySources(
         {
            ok: {
               sourceEntityId: "ok",
               sourceName: "healthy",
               physicalTableName: "ok_v1",
               generation: 1,
            },
         },
         {
            bad: {
               sourceEntityId: "bad",
               sourceName: "broken",
               physicalTableName: "bad_v1",
               reason: "Permission denied while writing to dataset analytics",
            },
         },
         {},
         new Map([
            ["ok", 1],
            ["bad", 1],
         ]),
      );

      expect(tally.sourcesFailed).toBe(1);
      expect(tally.sourcesBuilt, "a failed source is not a built one").toBe(1);
   });

   it("does not count a carried source as built", () => {
      // A reused table was not built by this run. Counting it as built would
      // report work the run never did.
      const carried = {
         reused: {
            sourceEntityId: "reused",
            sourceName: "prior",
            physicalTableName: "prior_v1",
         },
      };
      const tally = tallySources(
         {
            ...carried,
            fresh: {
               sourceEntityId: "fresh",
               sourceName: "new",
               physicalTableName: "new_v1",
               generation: 2,
            },
         },
         {},
         carried,
         new Map([["fresh", 2]]),
      );

      expect(tally.sourcesBuilt).toBe(1);
      expect(tally.sourcesReused).toBe(1);
      expect(tally.sourcesFailed).toBe(0);
   });
});

describe("tallySources and an entry the run only carried forward", () => {
   const entry = (id: string, generation: number, more = {}) => ({
      sourceEntityId: id,
      sourceName: id,
      physicalTableName: `${id}_v1`,
      generation,
      ...more,
   });

   it("counts an entry no instruction of the run wrote as untouched, not built", () => {
      // An extract a --source run did not touch rides the manifest with its old generation.
      const tally = tallySources(
         {
            untouched: entry("untouched", 4),
            fresh: entry("fresh", 7),
         },
         {},
         {},
         new Map([["fresh", 7]]),
      );
      expect(tally.sourcesBuilt).toBe(1);
      // Reused, so built, failed and reused account for every entry.
      expect(tally.sourcesReused).toBe(1);
      expect(tally.sourcesFailed).toBe(0);
   });

   it("counts an instructed entry by its generation, never its clock", () => {
      const tally = tallySources(
         {
            // The instruction's build reused an earlier one.
            kept: entry("kept", 3, { builtAt: "2999-01-01T00:00:00.000Z" }),
            // A refresh that applied nothing keeps the build before's.
            refreshed: entry("refreshed", 5, { refresh: "none" }),
            fresh: entry("fresh", 9, { builtAt: "2000-01-01T00:00:00.000Z" }),
         },
         {},
         {},
         new Map([
            ["kept", 4],
            ["refreshed", 6],
            ["fresh", 9],
         ]),
      );
      expect(tally.sourcesBuilt).toBe(2);
      expect(tally.sourcesReused).toBe(1);
   });
});

describe("upstreamReuseFromManifest", () => {
   const addressBySourceId = {
      "daily@m": "addr-daily",
      "sites@m": "addr-sites",
   };
   const daily = { name: "daily", sourceID: "daily@m" };
   const sites = { name: "sites", sourceID: "sites@m" };
   const builtEntries = {
      "addr-daily": {
         sourceEntityId: "addr-daily",
         sourceName: "daily",
         physicalTableName: "daily__g1",
         storageDestinationName: "lake",
      },
   };

   it("reused when every upstream's address is in the manifest the SQL was rendered with", () => {
      const out = upstreamReuseFromManifest({
         reached: [daily, sites],
         addressBySourceId,
         sqlInlinesStored: false,
         substituted: { "addr-daily": {}, "addr-sites": {} },
         full: { "addr-daily": {}, "addr-sites": {} },
         builtEntries: {},
      });
      expect(out).toEqual({
         fields: { upstreamReuse: "reused" },
         inManifestOnly: [],
         inlined: [],
      });
   });

   it("an entry handed over by reference counts, whatever it is called: the lookup is by address, never by name", () => {
      // A thin reference carries no sourceName. By address it is present.
      const out = upstreamReuseFromManifest({
         reached: [daily],
         addressBySourceId,
         sqlInlinesStored: false,
         substituted: { "addr-daily": { tableName: "daily__g1" } },
         full: { "addr-daily": { tableName: "daily__g1" } },
         builtEntries: {
            "addr-daily": {
               sourceEntityId: "addr-daily",
               physicalTableName: "daily__g1",
            },
         },
      });
      expect(out.fields).toEqual({ upstreamReuse: "reused" });
   });

   it("a build that inlines an upstream whose entry is in a storage destination says which destination holds it", () => {
      const out = upstreamReuseFromManifest({
         reached: [daily],
         addressBySourceId,
         sqlInlinesStored: true,
         substituted: {},
         full: { "addr-daily": {} },
         builtEntries,
      });
      expect(out.inManifestOnly).toEqual(["daily"]);
      expect(out.fields.upstreamReuse).toBe("reused");
      expect(out.inlined.join("; ")).toMatch(
         /'daily' is materialized in storage destination 'lake'/,
      );
   });

   it("a source with no stored upstream reports nothing", () => {
      expect(
         upstreamReuseFromManifest({
            reached: [],
            addressBySourceId,
            sqlInlinesStored: false,
            substituted: {},
            full: {},
            builtEntries: {},
         }).fields,
      ).toEqual({});
   });

   it("the compiler's reach is the floor: a stored table inlined past the walk is inlined, with a reason", () => {
      // Every upstream the walk named was read from its table, but the build
      // SQL differs from the SQL rendered with every stored entry available:
      // a join declared on a stored stop reached a stored table.
      const out = upstreamReuseFromManifest({
         reached: [daily],
         addressBySourceId,
         substituted: { "addr-daily": {} },
         full: { "addr-daily": {} },
         builtEntries: {},
         sqlInlinesStored: true,
      });
      expect(out.inManifestOnly).toEqual([]);
      expect(out.inlined.join("; ")).toMatch(
         /^the build SQL inlines a stored table reached through a refinement declared on a stored upstream/,
      );
   });

   it("the floor reports even when the walk named nothing", () => {
      const out = upstreamReuseFromManifest({
         reached: [],
         addressBySourceId,
         substituted: {},
         full: {},
         builtEntries: {},
         sqlInlinesStored: true,
      });
      expect(out.fields.upstreamReuse).toBe("reused");
   });

   it("an upstream with no content address is reached but unread: not a reason, not reported", () => {
      // Its SQL could not be rendered, so a build that read it would have
      // failed on its own render; the compiler's strict render is the oracle
      // for what the SQL reads, and it says nothing about this one.
      const out = upstreamReuseFromManifest({
         reached: [{ name: "given", sourceID: "given@m" }],
         addressBySourceId: { ...addressBySourceId, "given@m": undefined },
         substituted: {},
         full: {},
         builtEntries: {},
         sqlInlinesStored: false,
      });
      expect(out).toEqual({
         fields: {},
         inManifestOnly: [],
         inlined: [],
      });
   });

   it("two models' same-named sources resolve by id, not by name", () => {
      // `daily@a` was substituted; `daily@b`, at another address, is in the
      // full manifest only and the SQL inlined a stored table.
      const out = upstreamReuseFromManifest({
         reached: [
            { name: "daily", sourceID: "daily@a" },
            { name: "daily", sourceID: "daily@b" },
         ],
         addressBySourceId: { "daily@a": "addr-a", "daily@b": "addr-b" },
         substituted: { "addr-a": {} },
         full: { "addr-a": {}, "addr-b": {} },
         builtEntries: {},
         sqlInlinesStored: true,
      });
      expect(out.inManifestOnly).toEqual(["daily"]);
      expect(out.fields.upstreamReuse).toBe("reused");
   });

   it("a walk stop in no manifest is a join the SQL never reads: not a reason", () => {
      const out = upstreamReuseFromManifest({
         reached: [daily, sites],
         addressBySourceId,
         substituted: { "addr-daily": {} },
         full: { "addr-daily": {} },
         builtEntries: {},
         sqlInlinesStored: false,
      });
      expect(out.inlined).toEqual([]);
      expect(out.fields).toEqual({ upstreamReuse: "reused" });
   });

   it("a stop in a storage destination that the SQL never read is not a reason", () => {
      // In the full manifest, excluded from the warehouse manifest — and the
      // compare says nothing stored was inlined: a declared join the query
      // does not use. The build is the passthrough it always was.
      const out = upstreamReuseFromManifest({
         reached: [daily],
         addressBySourceId,
         substituted: {},
         full: { "addr-daily": {} },
         builtEntries,
         sqlInlinesStored: false,
      });
      expect(out.inManifestOnly).toEqual([]);
      expect(out.fields).toEqual({ upstreamReuse: "reused" });
   });

   it("a stop sharing the root's address is the table being built, not an upstream", () => {
      const out = upstreamReuseFromManifest({
         reached: [daily],
         addressBySourceId,
         substituted: {},
         full: {},
         builtEntries: {},
         sqlInlinesStored: false,
         rootAddress: "addr-daily",
      });
      expect(out).toEqual({
         fields: {},
         inManifestOnly: [],
         inlined: [],
      });
   });
});

describe("fileForCompiler", () => {
   const facts = {
      addressBySourceId: {
         "p@m": "addr-p-with-destination",
         "u@m": "addr-u",
         "x@m": undefined,
      },
      compilerKeyBySourceId: {
         "p@m": "key-p",
         "u@m": "addr-u",
         "x@m": "key-x",
      },
   };
   it("adds the entry of a source whose address folds in its destination under the compiler's key and leaves everything else alone", () => {
      const full = {
         entries: {
            "addr-p-with-destination": { tableName: "p__g1" },
            "addr-u": { tableName: "u__g1" },
         },
         strict: true,
      } as never;
      const out = fileForCompiler(full, facts) as unknown as {
         entries: Record<string, unknown>;
         strict: boolean;
      };
      expect(out.entries["key-p"]).toEqual({ tableName: "p__g1" });
      expect(out.entries["addr-p-with-destination"]).toEqual({
         tableName: "p__g1",
      });
      expect(Object.keys(out.entries).sort()).toEqual([
         "addr-p-with-destination",
         "addr-u",
         "key-p",
      ]);
      expect(out.strict).toBe(true);
   });
   it("returns the same manifest when nothing needs aliasing", () => {
      const full = { entries: { "addr-u": {} } } as never;
      expect(fileForCompiler(full, facts)).toBe(full);
   });
});

describe("strictMissSourceId", () => {
   it("names the source a compiler strict miss reports, and nothing else", () => {
      const miss = Object.assign(
         new Error(
            "Persisted source 'counts@file:///m.malloy' not found in manifest (buildId: abc); strict manifest mode forbids fallback to live compilation.",
         ),
         { code: "runtime-manifest-strict-miss" },
      );
      expect(strictMissSourceId(miss)).toEqual({
         sourceID: "counts@file:///m.malloy",
      });
      // The code is the contract: a reworded message is still a miss, of an
      // unnamed source.
      expect(
         strictMissSourceId(
            Object.assign(new Error("manifest has no entry"), {
               code: "runtime-manifest-strict-miss",
            }),
         ),
      ).toEqual({ sourceID: undefined });
      expect(
         strictMissSourceId(
            new Error("Persisted source 'x' not found in manifest"),
         ),
      ).toBeUndefined();
      expect(
         strictMissSourceId(
            Object.assign(new Error("boom"), { code: "other" }),
         ),
      ).toBeUndefined();
      expect(strictMissSourceId(undefined)).toBeUndefined();
   });
});

describe("wrongTierDetail", () => {
   const facts = {
      connectionsByAddress: { co: ["duckdb"] },
      withheldKeys: new Set(["shared"]),
   };
   it("names the storage destination an entry is in", () => {
      expect(
         wrongTierDetail("up", "up", { storageDestinationName: "lake" }, facts),
      ).toBe(
         "'up''s manifest entry is a table in storage destination 'lake', which a warehouse build cannot read, so this build does not use it",
      );
   });
   it("names an extract entry's destination", () => {
      expect(
         wrongTierDetail("up", "up", { destination: "lake" }, facts),
      ).toContain("in storage destination 'lake'");
   });
   it("says an address shared across connections names neither's table", () => {
      expect(wrongTierDetail("s", "shared", {}, facts)).toContain(
         "'s' shares its content address with a source on another connection",
      );
   });
   it("names the connection an entry was built on", () => {
      expect(
         wrongTierDetail("co", "co", { connectionName: "other" }, facts),
      ).toBe(
         "'co' is read on 'duckdb', but its manifest entry was built on 'other', so this build does not use it",
      );
   });
   it("says an entry names no connection", () => {
      expect(wrongTierDetail("co", "co", {}, facts)).toContain(
         "'co''s manifest entry names no connection",
      );
   });
});

describe("builtFromOf", () => {
   it("names no upstream for a build given no manifest", () => {
      expect(builtFromOf("SELECT 1", undefined, {}, "a")).toBeUndefined();
   });

   it("names each stored table the build SQL reads, but its own", () => {
      const built = builtFromOf(
         'SELECT * FROM "up_t"',
         {
            entries: { u1: { tableName: '"up_t"' }, me: { tableName: '"me"' } },
         } as never,
         {
            u1: {
               sourceEntityId: "u1",
               physicalTableName: "up_t",
               builtAt: "2026-11-01T00:00:00.000Z",
            } as never,
         },
         "me",
      );
      expect(built).toEqual([
         {
            sourceEntityId: "u1",
            physicalTableName: "up_t",
            builtAt: "2026-11-01T00:00:00.000Z",
         },
      ]);
   });
});

describe("reader reads the table of the source it reaches, not a same-SQL sibling", () => {
   const packages = planPackages();

   it("reader reads the table of the source it reaches, not a same-SQL sibling", async () => {
      // `one` and `two` compile to one SQL on one connection, so they share a
      // compiler key but have two tables. `reader` reads `two` only; its build
      // must read `two`'s table, never `one`'s.
      const { c } = await packages.plan({
         "m.malloy": `##! experimental { persistence }
source: orders is duckdb.sql("SELECT 1 AS region, 2 AS v")
#(materialize) name="one"
source: one is orders -> { group_by: region; aggregate: t is count() }
#(materialize) name="two"
source: two is orders -> { group_by: region; aggregate: t is count() }
#(materialize) name="reader"
source: reader is two -> { group_by: region; aggregate: s is t.sum() }
`,
      });
      const byName = (n: string) =>
         Object.entries(c.tables).find(([, t]) => t.source.name === n)!;
      const [oneID, one] = byName("one");
      const [twoID] = byName("two");
      const [, reader] = byName("reader");
      const [, two] = byName("two");
      expect(compilerBuildId(two.source, two.target)).toBe(
         compilerBuildId(one.source, one.target),
      );
      const oneAddress = c.addresses?.[oneID] as string;
      const twoAddress = c.addresses?.[twoID] as string;
      expect(oneAddress).not.toBe(twoAddress);
      const run = new Manifest();
      run.update(oneAddress, { tableName: "tbl_one" });
      run.update(twoAddress, { tableName: "tbl_two" });
      const planFacts = chainedPlanFacts(c);
      const reach = persistedReach(reader.source, {}, planFacts);
      expect(reach.reachedIds.has(twoID)).toBe(true);
      const manifest = fileForCompiler(
         run.buildManifest,
         {
            addressBySourceId: planFacts.addressBySourceId,
            compilerKeyBySourceId: planFacts.compilerKeyBySourceId,
         },
         reach.reachedIds,
      );
      const sql = buildSQLOf(reader.source, manifest, reader.target);
      expect(sql).toContain("tbl_two");
      expect(sql).not.toContain("tbl_one");
   });
});
