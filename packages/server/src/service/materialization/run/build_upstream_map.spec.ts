// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The build pin holds one resolution per upstream handle, keyed as the
// serving store keys them, and the manifest the compiler renders the build
// over (and every counterfactual render) is made from those resolutions.

import type { Manifest } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";

import { extractHandle, storedHandle } from "../domain/binding";
import {
   pinBuild,
   type UpstreamResolution,
   type ResolvedAs,
} from "../domain/build_resolution";
import type { BuildManifest, ManifestEntry } from "../domain/types";
import type { ChainedPlanFacts } from "./build_upstreams";

// One upstream of every kind a build meets:
// - `st`: a stored table built on its sources' connection (bound);
// - `ex`: an extract generation in a storage destination (refused);
// - `oc`: a stored table built on another connection (refused);
// - `mv`: a stored table whose table moved since its build (refused);
// - `lv`: a planned upstream the run holds no entry for (not in the map);
// - `nm` and `sib`: two stored tables at their own addresses that the
//   compiler files under one key, `nm-key` (bound).
const facts: ChainedPlanFacts = {
   persistSourceIds: new Set([
      "st@m",
      "ex@m",
      "oc@m",
      "mv@m",
      "lv@m",
      "nm@m",
      "sib@m",
   ]),
   aliasesBySourceName: {},
   addressBySourceId: {
      "st@m": "st",
      "ex@m": "ex",
      "oc@m": "oc",
      "mv@m": "mv",
      "lv@m": "lv",
      "nm@m": "nm-named",
      "sib@m": "sib",
   },
   compilerKeyBySourceId: {
      "st@m": "st",
      "ex@m": "ex",
      "oc@m": "oc",
      "mv@m": "mv",
      "lv@m": "lv",
      "nm@m": "nm-key",
      "sib@m": "nm-key",
   },
   namesByAddress: {
      st: ["st"],
      ex: ["ex"],
      oc: ["oc"],
      mv: ["mv"],
      lv: ["lv"],
      "nm-named": ["nm"],
      sib: ["sib"],
   },
   connectionsByAddress: {
      st: ["wh"],
      ex: ["wh"],
      oc: ["wh"],
      mv: ["wh"],
      lv: ["wh"],
      "nm-named": ["wh"],
      sib: ["wh"],
   },
};

const entries = {
   st: { connectionName: "wh", sourceName: "st" },
   ex: {
      connectionName: "wh",
      destination: "lake",
      extract: { address: "ex", generation: 1 },
   },
   oc: { connectionName: "other", sourceName: "oc" },
   mv: { connectionName: "wh", sourceName: "mv" },
   sib: { connectionName: "wh", sourceName: "sib" },
   "nm-named": { connectionName: "wh", sourceName: "nm" },
} as unknown as Record<string, ManifestEntry>;

const quoted = {
   st: { tableName: '"st_v1"' },
   ex: { tableName: '"ex__g1"' },
   oc: { tableName: '"oc_v1"' },
   mv: { tableName: '"mv_v1"' },
   sib: { tableName: '"sib_v1"' },
   "nm-named": { tableName: '"nm_v1"' },
};

const manifest = {
   buildManifest: { entries: quoted },
   strict: true,
} as unknown as Manifest;

const moved = new Map([["mv", { name: "mv" }]]);

const reachedSets: Record<string, ReadonlySet<string> | undefined> = {
   all: new Set(Object.keys(facts.addressBySourceId)),
   nm: new Set(["st@m", "nm@m"]),
   sib: new Set(["st@m", "sib@m"]),
   none: undefined,
};

/** A manifest as `key=table` lines, sorted, then its `strict`. */
function lines(m: BuildManifest): string[] {
   return [
      ...Object.entries(m.entries)
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([key, e]) => `${key}=${e.tableName.replaceAll('"', "")}`),
      `strict=${m.strict}`,
   ];
}

type Render = "A" | "B" | "C" | "Dbase" | "Dwith" | "Ewith" | "Ewithout";

// What the old path (the pin's filtered copy, filed by
// `manifestForCompiler`, at the commit before this one) handed the
// compiler for this fixture, captured from it: A the build's render, B the
// moved-read check with `mv` put back, C the inlining classification over
// every unmoved entry, D the host-supplied check without and with `oc` put
// back, E the key check's stored join with and without `st` (a pin with
// nothing moved). `nm-key` differs: it holds the table of the one sibling
// reached, and nothing where both are, or neither is known to be.
const OLD_PATH: Record<string, Record<Render, string[]>> = {
   all: {
      A: ["nm-named=nm_v1", "sib=sib_v1", "st=st_v1", "strict=true"],
      B: [
         "mv=mv_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      C: [
         "ex=ex__g1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dbase: ["nm-named=nm_v1", "sib=sib_v1", "st=st_v1", "strict=false"],
      Dwith: [
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewith: [
         "mv=mv_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewithout: ["mv=mv_v1", "nm-named=nm_v1", "sib=sib_v1", "strict=false"],
   },
   nm: {
      A: [
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=true",
      ],
      B: [
         "mv=mv_v1",
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      C: [
         "ex=ex__g1",
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dbase: [
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dwith: [
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewith: [
         "mv=mv_v1",
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewithout: [
         "mv=mv_v1",
         "nm-key=nm_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "strict=false",
      ],
   },
   sib: {
      A: [
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=true",
      ],
      B: [
         "mv=mv_v1",
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      C: [
         "ex=ex__g1",
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dbase: [
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dwith: [
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewith: [
         "mv=mv_v1",
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewithout: [
         "mv=mv_v1",
         "nm-key=sib_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "strict=false",
      ],
   },
   none: {
      A: ["nm-named=nm_v1", "sib=sib_v1", "st=st_v1", "strict=true"],
      B: [
         "mv=mv_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      C: [
         "ex=ex__g1",
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Dbase: ["nm-named=nm_v1", "sib=sib_v1", "st=st_v1", "strict=false"],
      Dwith: [
         "nm-named=nm_v1",
         "oc=oc_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewith: [
         "mv=mv_v1",
         "nm-named=nm_v1",
         "sib=sib_v1",
         "st=st_v1",
         "strict=false",
      ],
      Ewithout: ["mv=mv_v1", "nm-named=nm_v1", "sib=sib_v1", "strict=false"],
   },
};

describe("a build's upstream map", () => {
   const pin = pinBuild(entries, facts, moved);

   it("holds one resolution per upstream, keyed as the binding store keys it", () => {
      expect([...pin.upstreams]).toEqual([
         [storedHandle("st"), { state: "bind" }],
         [
            extractHandle("ex"),
            {
               state: "refused",
               code: "upstream-in-destination",
               destination: "lake",
            },
         ],
         [
            storedHandle("oc"),
            { state: "refused", code: "upstream-other-connection" },
         ],
         [storedHandle("mv"), { state: "refused", code: "upstream-moved" }],
         [storedHandle("sib"), { state: "bind" }],
         [storedHandle("nm-named"), { state: "bind" }],
      ] satisfies [string, UpstreamResolution][]);
      expect(pin.upstreams.has(storedHandle("lv"))).toBe(false);
      // What the build reads is what the map binds.
      expect([...pin.bound.keys()]).toEqual(["st", "sib", "nm-named"]);
      expect(pin.resolve("lv")).toBeUndefined();
   });

   it("renders the build over exactly what the map binds", () => {
      const rendered = pin.compilerManifest(
         { entries: quoted, strict: true },
         reachedSets.all,
      );
      const byAddress = Object.keys(rendered.entries).filter(
         (k) => k in entries,
      );
      expect(byAddress.sort()).toEqual(["nm-named", "sib", "st"]);
   });

   for (const [label, reached] of Object.entries(reachedSets)) {
      it(`hands the compiler what the old path did, every render (reached: ${label})`, () => {
         const q = { entries: quoted, strict: manifest.strict };
         const loose = { entries: quoted, strict: false };
         const renders: Record<
            Render,
            [ReturnType<typeof pinBuild>, ResolvedAs | undefined, typeof q]
         > = {
            A: [pin, undefined, q],
            B: [pin, { bind: ["mv"] }, loose],
            C: [
               pin,
               { bind: Object.keys(quoted).filter((a) => !moved.has(a)) },
               loose,
            ],
            Dbase: [pin, undefined, loose],
            Dwith: [pin, { bind: ["oc"] }, loose],
            Ewith: [pinBuild(entries, facts), undefined, loose],
            Ewithout: [pinBuild(entries, facts), { unbind: ["st"] }, loose],
         };
         for (const [render, [p, as, base]] of Object.entries(renders)) {
            expect(
               lines(p.compilerManifest(base, reached, as)),
               render,
            ).toEqual(OLD_PATH[label][render as Render]);
         }
      });
   }

   it("never hands the compiler a withheld key, even when a counterfactual binds it", () => {
      const withheld = pinBuild(
         { st: entries.st },
         { ...facts, withheldKeys: new Set(["st"]) },
      );
      expect(withheld.upstreams.get(storedHandle("st"))).toEqual({
         state: "refused",
         code: "upstream-withheld",
      });
      const out = withheld.compilerManifest(
         { entries: quoted },
         reachedSets.all,
         { bind: ["st"] },
      );
      expect("st" in out.entries).toBe(false);
   });

   it("never hands a reached source a sibling's table whose address is the key they share", () => {
      // `k` is both a source's address and the key the compiler files
      // `y` under; the build reaches only `y`, which has no table, so the
      // key holds nothing rather than `k`'s table, which may be of
      // another age.
      const shared = {
         addressBySourceId: { "k@m": "k", "y@m": "y" },
         compilerKeyBySourceId: { "k@m": "k", "y@m": "k" },
      };
      const p = pinBuild(
         { k: { connectionName: "wh" } } as unknown as Record<
            string,
            ManifestEntry
         >,
         { ...shared, connectionsByAddress: { k: ["wh"], y: ["wh"] } },
      );
      const manifest: BuildManifest = {
         entries: { k: { tableName: '"k_v1"' } },
      };
      expect(p.compilerManifest(manifest, new Set(["y@m"])).entries).toEqual(
         {},
      );
      // Reaching `k` alone, it is `k`'s own table, and stays. Reaching both,
      // the key may be looked up for `y`, so it holds nothing.
      expect(p.compilerManifest(manifest, new Set(["k@m"])).entries).toEqual({
         k: { tableName: '"k_v1"' },
      });
      expect(
         p.compilerManifest(manifest, new Set(["y@m", "k@m"])).entries,
      ).toEqual({});
   });

   it("never fills a key a reached source claims with a sibling's table it does not reach", () => {
      // `y` (reached, no table) and `s` (not reached, a table) are filed
      // under one key `K` that is neither's address: `K` holds nothing,
      // never `s`'s table, which may be of another age.
      const facts2 = {
         addressBySourceId: { "s@m": "s", "y@m": "y" },
         compilerKeyBySourceId: { "s@m": "K", "y@m": "K" },
         connectionsByAddress: { s: ["wh"], y: ["wh"] },
      };
      const p = pinBuild(
         { s: { connectionName: "wh" } } as unknown as Record<
            string,
            ManifestEntry
         >,
         facts2,
      );
      const manifest: BuildManifest = {
         entries: { s: { tableName: '"s_v1"' } },
      };
      expect(p.compilerManifest(manifest, new Set(["y@m"])).entries).toEqual({
         s: { tableName: '"s_v1"' },
      });
      // Nor is `s`'s table filed where neither is known to be reached,
      // except for a render that only asks what else is missing.
      expect(p.compilerManifest(manifest, new Set()).entries).toEqual({
         s: { tableName: '"s_v1"' },
      });
      expect(
         p.compilerManifest(manifest, new Set(), { twins: "any" }).entries,
      ).toEqual({
         s: { tableName: '"s_v1"' },
         K: { tableName: '"s_v1"' },
      });
   });

   it("files one table that two sources of a key both have", () => {
      const facts2 = {
         addressBySourceId: { "s@m": "s", "y@m": "y" },
         compilerKeyBySourceId: { "s@m": "K", "y@m": "K" },
         connectionsByAddress: { s: ["wh"], y: ["wh"] },
      };
      const entry = { connectionName: "wh" } as unknown as ManifestEntry;
      const table = { tableName: '"t_v1"' };
      const { entries }: { entries: Record<string, unknown> } = pinBuild(
         { s: entry, y: entry },
         facts2,
      ).compilerManifest(
         { entries: { s: table, y: table } },
         new Set(["s@m", "y@m"]),
      );
      expect(entries).toEqual({ s: table, y: table, K: table });
   });
});
