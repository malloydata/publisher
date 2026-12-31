// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The build-run half of the binding store: one build's upstream entries,
// each resolved once at its pin, and every reader of a build's upstreams
// (the render's manifest, the connection refusal, the reasons) reading the
// same resolution.

import { describe, expect, it } from "bun:test";

import {
   connectionRefusalDetail,
   pinBuild,
   refusedForConnection,
   resolveUpstream,
   type UpstreamFacts,
} from "./build_resolution";

const facts: UpstreamFacts = {
   namesByAddress: { up: ["up"], co: ["co"], sh: ["sh"] },
   connectionsByAddress: { up: ["wh"], co: ["wh"], sh: ["wh", "other"] },
   withheldKeys: new Set(["sh"]),
   digestSharedConnections: {
      has: (c) => c === "wh",
      unread: () => false,
   },
};

describe("resolveUpstream", () => {
   it("binds a warehouse entry built on its sources' connection", () => {
      expect(resolveUpstream("co", { connectionName: "wh" }, facts)).toEqual({
         state: "bind",
      });
   });

   it("refuses, connection first, then the storage destination", () => {
      expect(resolveUpstream("sh", { connectionName: "wh" }, facts)).toEqual({
         state: "refused",
         code: "upstream-withheld",
      });
      expect(
         resolveUpstream(
            "co",
            { connectionName: "other", destination: "lake" },
            facts,
         ),
      ).toEqual({
         state: "refused",
         code: "upstream-other-connection",
         destination: "lake",
      });
      expect(resolveUpstream("co", {}, facts)).toEqual({
         state: "refused",
         code: "upstream-connection-unproven",
      });
      expect(
         resolveUpstream(
            "up",
            { connectionName: "wh", destination: "lake" },
            facts,
         ),
      ).toEqual({
         state: "refused",
         code: "upstream-in-destination",
         destination: "lake",
      });
   });

   it("says unread when a peer's digest could not be read", () => {
      const r = resolveUpstream(
         "co",
         {},
         {
            ...facts,
            digestSharedConnections: { has: () => true, unread: () => true },
         },
      );
      expect(r).toEqual({
         state: "refused",
         code: "upstream-connection-unread",
      });
      expect(refusedForConnection(r)).toBe(true);
      expect(connectionRefusalDetail("co", "co", {}, r, facts)).toContain(
         "could not be read",
      );
   });

   it("never refuses a destination entry for its connection alone", () => {
      const r = resolveUpstream(
         "up",
         { connectionName: "wh", storageDestinationName: "lake" },
         facts,
      );
      expect(refusedForConnection(r)).toBe(false);
   });
});

describe("pinBuild", () => {
   const entries = {
      co: { connectionName: "wh" },
      up: { connectionName: "wh", destination: "lake" },
      mv: { connectionName: "wh" },
      sh: { connectionName: "wh" },
   };
   const quoted = {
      entries: {
         co: { tableName: '"co_v1"' },
         up: { tableName: '"up__g1"' },
         mv: { tableName: '"mv_v1"' },
         sh: { tableName: '"sh_v1"' },
      },
      strict: true,
   };
   const moved = new Map([["mv", { name: "mv" }]]);
   const pinned = pinBuild(
      entries,
      {
         ...facts,
         namesByAddress: { ...facts.namesByAddress, mv: ["mv"] },
         connectionsByAddress: { ...facts.connectionsByAddress, mv: ["wh"] },
      },
      moved,
   );

   it("resolves each entry once, a moved table refused after the rest", () => {
      expect(pinned.resolve("co")).toEqual({ state: "bind" });
      expect(pinned.resolve("mv")).toEqual({
         state: "refused",
         code: "upstream-moved",
      });
      expect(pinned.resolve("up")?.state).toBe("refused");
      expect(pinned.resolve("sh")).toEqual({
         state: "refused",
         code: "upstream-withheld",
      });
      expect(pinned.resolve("absent")).toBeUndefined();
      expect([...pinned.bound.entries()]).toEqual([["co", "stored:co"]]);
   });

   it("hands the render only what it binds, with the run's quoting and strict", () => {
      expect(pinned.manifestOf(quoted) as unknown).toEqual({
         entries: { co: { tableName: '"co_v1"' } },
         strict: true,
      });
   });

   it("gives the reason its resolution names", () => {
      expect(pinned.unusable("up", "up", entries.up)).toContain(
         "storage destination 'lake'",
      );
      expect(pinned.unusable("sh", "sh", entries.sh)).toContain(
         "shares its content address",
      );
   });
});
