// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Value search's two shared pieces.
 *
 * 1. The matcher, pure: the scoring table is pinned number by number.
 * 2. The lookup query over a REAL Malloy model on DuckDB: this is where gates
 *    are checked, because the gate is enforced by the query path and a
 *    stand-in would only test itself.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { AccessDeniedError, QueryCancelledError } from "../../errors";
import { parseRetrievalConfig } from "../../settings/retrieval_config";
import type { Model } from "../../service/package/model";
import { modelFromFile } from "../../test_helpers/model_from_file";
import { indexValueFetcherFor } from "../index/values_index";
import { valueFetcherFor } from "./values";
import { keptValues } from "./judge";
import { ValueIndex } from "../index/values_index";
import { RetrievalRegistry } from "../registry";
import {
   editDistance,
   filterStem,
   matchValues,
   normalizeText,
   scoreValue,
} from "./value_match";
import { fakeOf } from "../../test_helpers/store_fakes";
import type { PackageLookup } from "../../service/server_root/environment_ports";

// ---------------------------------------------------------------------------
// 1. The matcher
// ---------------------------------------------------------------------------

describe("value matching", () => {
   const STORED = "Home Gardeners (In-Season)";

   it("scores each kind of match at its published number", () => {
      const score = (q: string) => scoreValue(q, STORED);
      expect(score("Home Gardeners (In-Season)")).toBe(1);
      // Same after case, punctuation and spacing are normalized.
      expect(score("home gardeners in season")).toBe(0.98);
      expect(score("HOME  GARDENERS")).toBe(0.9167);
      // Prefix of a word ("gardener" of "gardeners").
      expect(score("home gardener")).toBe(0.8629);
      // One edit, and a swap of two letters counted as one edit.
      expect(score("home gardenrs")).toBe(0.7948);
      expect(score("home gardneers")).toBe(0.8021);
      // Part of the value.
      expect(score("in-season")).toBe(0.875);
      expect(score("season")).toBe(0.85);
      // No word in common.
      expect(score("home shoppers")).toBe(0);
   });

   it("does not match a value on one word of a two-word phrase", () => {
      // Found live: "region 3" returned every "Region N" at 0.5 each.
      expect(scoreValue("region 3", "Region 0")).toBe(0);
      expect(scoreValue("home buyers", "Home Gardeners")).toBe(0);
      expect(scoreValue("region 3", "Region 3")).toBe(0.98);
   });

   it("does not hold a phrase as whole words when a value has only one of its words", () => {
      // The value index's word match, and the judge's "holds a named value
      // as whole words" rule, both need every word of a multi-word phrase.
      const index = new ValueIndex(
         ["West Denver", "Denver Metro", "Mile High Stadium"].map((value) => ({
            value,
            normalized: normalizeText(value),
            count: 1,
            dimension: "d",
            origin: "data" as const,
         })),
      );
      const words = index
         .nominate(["Denver Metro Area"])
         .flatMap((n) => n.matches)
         .filter((m) => m.how === "words" || m.how === "exact");
      expect(words.map((m) => m.value)).not.toContain("West Denver");
      expect(
         keptValues(
            [{ value: "West Denver" }, { value: "Denver Metro North" }],
            ["Denver Metro"],
         ).map((v) => v.value),
      ).toEqual(["Denver Metro North"]);
   });

   it("ranks a closer value above a longer one and breaks ties stably", () => {
      const hits = matchValues("home gardeners", [
         "Home Shoppers",
         "Home Gardeners (In-Season) 2024",
         "Home Gardeners",
         "Home Gardeners (In-Season)",
         "Travel Seekers",
      ]);
      expect(hits).toEqual([
         { value: "Home Gardeners", score: 0.98 },
         { value: "Home Gardeners (In-Season)", score: 0.9167 },
         { value: "Home Gardeners (In-Season) 2024", score: 0.8966 },
      ]);
   });

   it("keeps at most the asked number of values", () => {
      const values = Array.from({ length: 30 }, (_, i) => `Auto ${i}`);
      expect(matchValues("auto", values)).toHaveLength(10);
      expect(matchValues("auto", values, 3)).toHaveLength(3);
   });

   it("normalizes case, accents, punctuation and spacing", () => {
      expect(normalizeText("  Café   Au-Lait! ")).toBe("cafe au lait");
   });

   it("counts a swap of neighbouring letters as one edit", () => {
      expect(editDistance("gardneers", "gardeners", 2)).toBe(1);
      expect(editDistance("abc", "xyz", 1)).toBe(2);
   });

   it("builds the text-filter stem from the longest word, four letters", () => {
      expect(filterStem("the Home Gardeners")).toBe("gard");
      expect(filterStem("ab")).toBeUndefined();
   });

   it("cuts the stem by character, never through a surrogate pair", () => {
      // U+20000 is one letter in two UTF-16 units; a cut by unit would leave
      // half of it, which the value scan refuses as not a letter.
      expect(filterStem("abc\u{20000}de")).toBe("abc\u{20000}");
   });
});

// ---------------------------------------------------------------------------
// Settings
// ---------------------------------------------------------------------------

describe("retrieval.dimensionValues settings", () => {
   it("accepts enabled and givens, and names the valid keys on any other", () => {
      expect(
         parseRetrievalConfig({ dimensionValues: { enabled: false } })
            ?.dimensionValues,
      ).toEqual({ enabled: false });
      expect(() =>
         parseRetrievalConfig({ dimensionValues: { maxDimensions: 5 } }),
      ).toThrow(
         "Invalid retrieval.dimensionValues: unknown key 'maxDimensions'. Valid keys: enabled, givens.",
      );
      expect(() =>
         parseRetrievalConfig({ dimensionValues: { enabled: "no" } }),
      ).toThrow(
         'Invalid retrieval.dimensionValues.enabled: expected a boolean, got "no". Fix: "enabled": false',
      );
   });

   it("reads givens per package, one value or a list, and refuses what it cannot read with", () => {
      expect(
         parseRetrievalConfig({
            dimensionValues: {
               givens: {
                  reports: { REPORT_ID: 123, REGION: ["us", "eu", "us"] },
               },
            },
         })?.dimensionValues,
      ).toEqual({
         givens: { reports: { REPORT_ID: [123], REGION: ["us", "eu"] } },
      });
      const fix = `Fix: "givens": { "<package>": { "REPORT_ID": [123, 456] } }`;
      expect(() =>
         parseRetrievalConfig({ dimensionValues: { givens: ["reports"] } }),
      ).toThrow(
         `Invalid retrieval.dimensionValues.givens: expected an object of packages, got ["reports"]. ${fix}`,
      );
      for (const bad of [[], [{ id: 1 }], null, Number.NaN]) {
         expect(() =>
            parseRetrievalConfig({
               dimensionValues: { givens: { reports: { REPORT_ID: bad } } },
            }),
         ).toThrow(
            "Invalid retrieval.dimensionValues.givens.reports.REPORT_ID: expected a string, number or boolean, or a non-empty list of them",
         );
      }
      const many = Array.from({ length: 8 }, (_, i) => i);
      expect(() =>
         parseRetrievalConfig({
            dimensionValues: { givens: { reports: { A: many, B: many } } },
         }),
      ).toThrow(
         "Invalid retrieval.dimensionValues.givens.reports: its lists make 64 combinations, and each is one read per indexed dimension; at most 50. Fix: list fewer values",
      );
   });
});

const REAL_MODEL = `##! experimental.givens

given:
  role :: string
  TENANTS :: string[]
  TENANT :: string

source: seg_data is duckdb.sql("""
  select * from (values
    ('acme',   'Home Gardeners (In-Season)', 'US'),
    ('acme',   'Home Shoppers',              'US'),
    ('globex', 'Home Gardeners (Former)',    'EU'),
    ('globex', 'Travel Seekers',             'EU')
  ) t(tenant, segment_name, market)
""")

source: open_segments is seg_data extend {
  dimension: segment is segment_name
}

#(authorize) 'analyst' = $role
source: locked_segments is seg_data extend {
  dimension: segment is segment_name
}

#(access_filter) tenant in $TENANTS
source: tenant_segments is seg_data extend {
  dimension: segment is segment_name
}

#(access_filter) tenant = $TENANT
source: keyed_segments is seg_data extend {
  dimension: segment is segment_name
}

source: scoped_segments is seg_data extend {
  where: tenant = $TENANT
  dimension: segment is segment_name
}

#(access_filter) tenant in $TENANTS
#(filter) name=tenant dimension=tenant_name type=equal
source: filtered_segments is seg_data extend {
  dimension: segment is segment_name
  dimension: tenant_name is tenant
}
`;

describe("the lookup query over a real model (gates are the query path's)", () => {
   let dir: string;
   let duckdb: DuckDBConnection;
   let store: PackageLookup;
   let realModel: Model;

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "values-real-"));
      fs.writeFileSync(path.join(dir, "m.malloy"), REAL_MODEL);
      duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      const model = await modelFromFile({
         packageName: "pkg",
         packagePath: dir,
         modelPath: "m.malloy",
         connections: new Map<string, Connection>([["duckdb", duckdb]]),
      });
      expect(
         (model as unknown as { compilationError?: Error }).compilationError,
      ).toBeUndefined();
      realModel = model;
      const pkg = {
         listModels: async () => [{ path: "m.malloy" }],
         getModel: (p: string) => (p === "m.malloy" ? model : undefined),
         getVersionId: () => undefined,
         getDeclaredQueryMetadata: () => null,
      };
      store = fakeOf<PackageLookup>({
         getEnvironment: async () => ({
            assertCanAdmitQuery: () => undefined,
            getPackage: async () => pkg,
            getStaleCompileErrors: () => new Map(),
            getApiConnection: (name: string) => ({
               name,
               type: "duckdb",
               queryMetadataEnforced: { team: "analytics" },
            }),
            isConfiguredStorageUrl: () => false,
         }),
      });
   });

   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const read = (source: string, givens?: Record<string, unknown>) =>
      valueFetcherFor(new RetrievalRegistry())({
         environmentStore: store,
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         source,
         dimension: "segment",
         limit: 100,
         timeoutMs: 10_000,
         ...(givens ? { givens } : {}),
      });
   const sorted = (r: { values: string[] }) => [...r.values].sort();

   it("runs through the query path: the connection's enforced query-metadata layer, and the caller's cancel", async () => {
      const runQuery = realModel.runQuery.bind(realModel);
      const seen: Array<{
         queryMetadataInput?: unknown;
         abortSignal?: AbortSignal;
      }> = [];
      realModel.runQuery = ((...args: Parameters<Model["runQuery"]>) => {
         seen.push(
            args[1] as {
               queryMetadataInput?: unknown;
               abortSignal?: AbortSignal;
            },
         );
         return runQuery(...args);
      }) as Model["runQuery"];
      try {
         await read("open_segments");
         const input = seen[0]?.queryMetadataInput as
            | {
                 environment?: string;
                 connectionMetadata?: (name: string) => unknown;
              }
            | undefined;
         expect(input?.environment).toBe("env");
         expect(input?.connectionMetadata?.("duckdb")).toEqual({
            default: undefined,
            enforced: { team: "analytics" },
         });

         const gone = new AbortController();
         gone.abort(new Error("client went away"));
         // Cancelled, not answered: the caller left before it ran.
         await expect(
            valueFetcherFor(new RetrievalRegistry())({
               environmentStore: store,
               environmentName: "env",
               packageName: "pkg",
               modelPath: "m.malloy",
               source: "open_segments",
               dimension: "segment",
               limit: 100,
               timeoutMs: 10_000,
               clientSignal: gone.signal,
            }),
         ).rejects.toBeInstanceOf(QueryCancelledError);
         // The caller's cancel reaches the query's own signal.
         expect(seen[1]?.abortSignal?.aborted).toBe(true);
      } finally {
         realModel.runQuery = runQuery;
      }
   });

   it("reads an ungated source's values, without any givens", async () => {
      const read1 = await read("open_segments");
      expect(read1.truncated).toBe(false);
      expect(sorted(read1)).toEqual([
         "Home Gardeners (Former)",
         "Home Gardeners (In-Season)",
         "Home Shoppers",
         "Travel Seekers",
      ]);
   });

   it("withholds an #(authorize) source from a caller who sends no givens, then serves the one who sends the right ones", async () => {
      await expect(read("locked_segments")).rejects.toBeInstanceOf(
         AccessDeniedError,
      );
      await expect(
         read("locked_segments", { role: "intern" }),
      ).rejects.toBeInstanceOf(AccessDeniedError);
      const admitted = await read("locked_segments", { role: "analyst" });
      expect(sorted(admitted)).toHaveLength(4);
   });

   it("returns values only from the rows an #(access_filter) admits, and none when the gate cannot apply", async () => {
      const acme = await read("tenant_segments", { TENANTS: ["acme"] });
      expect(sorted(acme)).toEqual([
         "Home Gardeners (In-Season)",
         "Home Shoppers",
      ]);
      const globex = await read("tenant_segments", { TENANTS: ["globex"] });
      expect(sorted(globex)).toEqual([
         "Home Gardeners (Former)",
         "Travel Seekers",
      ]);
      // A tenant that owns no rows sees no values, with no error.
      const nobody = await read("tenant_segments", { TENANTS: ["nobody"] });
      expect(nobody.values).toEqual([]);
      // Without the given the filter cannot apply, so nothing is read.
      await expect(read("tenant_segments")).rejects.toThrow();
   });

   it("reads only the rows filter_params select, beside the givens the row gate reads", async () => {
      const lookup = (filterParams?: Record<string, string | string[]>) =>
         valueFetcherFor(new RetrievalRegistry())({
            environmentStore: store,
            environmentName: "env",
            packageName: "pkg",
            modelPath: "m.malloy",
            source: "filtered_segments",
            dimension: "segment",
            limit: 100,
            timeoutMs: 10_000,
            givens: { TENANTS: ["acme", "globex"] },
            ...(filterParams ? { filterParams } : {}),
         });
      expect(sorted(await lookup())).toHaveLength(4);
      expect(sorted(await lookup({ tenant: "globex" }))).toEqual([
         "Home Gardeners (Former)",
         "Travel Seekers",
      ]);
   });

   it("reads only the values containing a stem, when one is given", async () => {
      const filtered = await valueFetcherFor(new RetrievalRegistry())({
         environmentStore: store,
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         source: "open_segments",
         dimension: "segment",
         limit: 100,
         stem: "gard",
         timeoutMs: 10_000,
      });
      expect(sorted(filtered)).toEqual([
         "Home Gardeners (Former)",
         "Home Gardeners (In-Season)",
      ]);
   });

   // A stem goes inside a `~` (LIKE) pattern, where `%` and `_` are wildcards
   // and a quote would end the string. filterStem yields letters and digits;
   // anything else is refused, so a direct caller cannot widen the match.
   it("refuses a stem holding a LIKE wildcard or a quote, instead of widening the match", async () => {
      for (const stem of ["%", "g_rd", "gard' or true or '"]) {
         await expect(
            valueFetcherFor(new RetrievalRegistry())({
               environmentStore: store,
               environmentName: "env",
               packageName: "pkg",
               modelPath: "m.malloy",
               source: "open_segments",
               dimension: "segment",
               limit: 100,
               stem,
               timeoutMs: 10_000,
            }),
         ).rejects.toThrow("only letters and digits");
      }
   });

   const keyedRead = (
      source: string,
      givens?: Record<string, unknown>,
      partitionColumns?: string[],
   ) =>
      indexValueFetcherFor(new RetrievalRegistry())({
         environmentStore: store,
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         source,
         dimension: "segment",
         limit: 10,
         timeoutMs: 10_000,
         ...(givens ? { givens } : {}),
         ...(partitionColumns ? { partitionColumns } : {}),
      });
   const byKey = (r: { values: Array<{ value: string; key?: string }> }) =>
      r.values.map((v) => `${v.key}:${v.value}`).sort();

   it("never reads a keyed source without the givens that name its keys", async () => {
      await expect(
         keyedRead("keyed_segments", undefined, ["tenant"]),
      ).rejects.toThrow(
         "Only the index build reads a keyed source's values, and only with the givens that name its keys",
      );
   });

   it("with configured givens, reads a keyed source through its gate: that key's values only", async () => {
      expect(
         byKey(
            await keyedRead("keyed_segments", { TENANT: "acme" }, ["tenant"]),
         ),
      ).toEqual(["acme:Home Gardeners (In-Season)", "acme:Home Shoppers"]);
   });

   it("reads a source scoped by a where: on a given only when the givens name it", async () => {
      await expect(keyedRead("scoped_segments")).rejects.toThrow(
         "Given 'TENANT' has no value and no default",
      );
      expect(
         (await keyedRead("scoped_segments", { TENANT: "acme" })).values
            .map((v) => v.value)
            .sort(),
      ).toEqual(["Home Gardeners (In-Season)", "Home Shoppers"]);
   });

   it("sends the index's read only the givens its model declares", async () => {
      // Malloy refuses a given the model does not declare; the configured
      // givens are one set for every model in the package.
      expect(
         (await keyedRead("open_segments", { OTHER_MODELS_GIVEN: 1 })).values,
      ).toHaveLength(4);
   });

   it("reads the index's counted values through the same query, gates included", async () => {
      const indexRead = (source: string, dimension: string, limit: number) =>
         indexValueFetcherFor(new RetrievalRegistry())({
            environmentStore: store,
            environmentName: "env",
            packageName: "pkg",
            modelPath: "m.malloy",
            source,
            dimension,
            limit,
            timeoutMs: 10_000,
         });
      const markets = await indexRead("open_segments", "market", 10);
      expect(markets.truncated).toBe(false);
      expect(
         [...markets.values].sort((a, b) => a.value.localeCompare(b.value)),
      ).toEqual([
         { value: "EU", count: 2 },
         { value: "US", count: 2 },
      ]);
      const cut = await indexRead("open_segments", "segment", 2);
      expect(cut.values).toHaveLength(2);
      expect(cut.truncated).toBe(true);
      // The index read sends no givens, so a gated source refuses it.
      await expect(
         indexRead("locked_segments", "segment", 10),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });
});

describe("the words of a lookup that cannot be set up", () => {
   it("are the ones installed, not the cause's", async () => {
      const registry = new RetrievalRegistry({
         setupWording: {
            modelNotFound: () => {
               throw new Error("unused");
            },
            setupError: (cause) => ({
               message: `worded by the adapter: ${(cause as Error).message}`,
               suggestions: [],
            }),
         },
      });
      await expect(
         valueFetcherFor(registry)({
            environmentStore: {
               getEnvironment: async () => {
                  throw new Error("no such place");
               },
            } as unknown as PackageLookup,
            environmentName: "env",
            packageName: "pkg",
            modelPath: "m.malloy",
            source: "s",
            dimension: "d",
            limit: 5,
            timeoutMs: 1000,
         }),
      ).rejects.toThrow("worded by the adapter: no such place");
   });
});
