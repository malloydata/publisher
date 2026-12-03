// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A content address names one connection's table. Two connections a host
 * gives one fingerprint (their digest) address identical SQL alike, and
 * Malloy substitutes a stored table by its key alone, so a key sources on two
 * connections share is withheld from all of them: none has an address, none
 * is built or served, and no manifest handed to the compiler holds the key.
 * A source whose connection has no digest has no address either, rather than
 * one hashed from `undefined` that every such connection would share.
 */

import type { BuildTarget } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../test_helpers/settings_env";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { errorCodeOf } from "../../../error_code";
import {
   computeSourceEntityId,
   planAddresses,
   planAddressOf,
   plannedAddressOf,
   plannedTargetOf,
   withheldKeysOf,
} from "./addressing";
import {
   manifestForCompiler,
   refuseUnprovenUpstreams,
} from "../run/build_upstreams";
import { UpstreamConnectionUnprovenError } from "../../../errors";
import { classifyBuildError } from "../run/build_failure_class";

function table(source: ReturnType<typeof fakeSource>) {
   return { source, target: plannedTargetOf(source)! };
}

describe("an address sources on two connections share", () => {
   const a = fakeSource({
      name: "orders_a",
      sourceEntityId: "shared",
      connectionName: "tenant_a",
   });
   const b = fakeSource({
      name: "orders_b",
      sourceEntityId: "shared",
      connectionName: "tenant_b",
   });
   const own = fakeSource({
      name: "orders_own",
      sourceEntityId: "own",
      connectionName: "tenant_a",
   });
   const plan = {
      tables: { a: table(a), b: table(b), own: table(own) },
      connectionDigests: { tenant_a: "fp", tenant_b: "fp" },
   };
   const addresses = planAddresses(plan);

   it("is withheld from every source it keys, and no other", () => {
      expect(addresses.own).toBe("own");
      for (const id of ["a", "b"]) {
         expect(() => planAddressOf({ addresses }, id)).toThrow(
            /a source on another connection/,
         );
         let thrown: unknown;
         try {
            planAddressOf({ addresses }, id);
         } catch (err) {
            thrown = err;
         }
         expect(errorCodeOf(thrown)).toBe("address_shared_across_connections");
      }
      expect([...withheldKeysOf(addresses)]).toEqual(["shared"]);
   });

   it("is never recomputed for a source the plan withheld it from", () => {
      const planned = { ...plan, addresses };
      expect(() => plannedAddressOf(planned, "a", a)).toThrow(
         /another connection/,
      );
      // Not the table planned there: computed, and still refused.
      expect(() => plannedAddressOf(planned, "own", b)).toThrow(
         /another connection/,
      );
      expect(plannedAddressOf(planned, "own", own)).toBe("own");
   });

   it("is left out of every manifest handed to the compiler", () => {
      const manifest = manifestForCompiler(
         {
            entries: {
               shared: { tableName: "tenant_a.orders_built" },
               own: { tableName: "tenant_a.orders_own" },
            },
            strict: false,
         },
         {
            addressBySourceId: { own: "own" },
            compilerKeyBySourceId: { own: "own" },
            withheldKeys: withheldKeysOf(addresses),
         },
      );
      expect(Object.keys(manifest.entries)).toEqual(["own"]);
   });

   it("is not withheld when every source at it is on one connection", () => {
      const again = fakeSource({
         name: "orders_again",
         sourceEntityId: "shared",
         connectionName: "tenant_a",
      });
      const one = planAddresses({
         tables: { a: table(a), again: table(again) },
         connectionDigests: { tenant_a: "fp" },
      });
      expect(one).toEqual({ a: "shared", again: "shared" });
      expect(withheldKeysOf(one).size).toBe(0);
   });
});

describe("a source whose connection has no digest", () => {
   const source = fakeSource({
      name: "orders",
      sourceEntityId: "unused",
      connectionName: "unresolved",
   });
   // A target with no chosen address: hashed from its SQL and the digest.
   const target = {
      sql: "SELECT 1",
      buildId: "id",
      sources: [],
   } as unknown as BuildTarget;

   it("has no address, never one hashed from an undefined digest", () => {
      let thrown: unknown;
      try {
         computeSourceEntityId(source, {}, target);
      } catch (err) {
         thrown = err;
      }
      expect(errorCodeOf(thrown)).toBe("connection_unresolved");
      // With a digest it has one.
      expect(
         computeSourceEntityId(source, { unresolved: "fp" }, target),
      ).toMatch(/^[0-9a-f]{64}$/);
   });

   it("is unaddressable in its plan", () => {
      const addresses = planAddresses({
         tables: { s: { source, target } },
         connectionDigests: {},
      });
      expect(typeof addresses.s).toBe("object");
      expect(() => planAddressOf({ addresses }, "s")).toThrow(
         /did not resolve/,
      );
   });
});

describe("what else a shared address withholds", () => {
   const a = fakeSource({
      name: "s_a",
      sourceEntityId: "shared",
      connectionName: "alpha",
   });
   const z = fakeSource({
      name: "s_z",
      sourceEntityId: "shared",
      connectionName: "zeta",
   });
   const d = fakeSource({
      name: "d_z",
      sourceEntityId: "own_d",
      connectionName: "zeta",
   });
   const e = fakeSource({
      name: "e_z",
      sourceEntityId: "own_e",
      connectionName: "zeta",
   });

   it("withholds a downstream of a withheld source, transitively, with its own code", () => {
      const addresses = planAddresses({
         tables: { a: table(a), z: table(z), d: table(d), e: table(e) },
         connectionDigests: { alpha: "fp", zeta: "fp" },
         builds: [
            { dependsOn: { a: [] } },
            { dependsOn: { z: [], d: ["z"], e: ["d"] } },
         ],
      });
      for (const id of ["d", "e"]) {
         let thrown: unknown;
         try {
            planAddressOf({ addresses }, id);
         } catch (err) {
            thrown = err;
         }
         expect(errorCodeOf(thrown)).toBe(
            "upstream_address_shared_across_connections",
         );
      }
      // Its own table is withheld too: one built before this rule may hold
      // another connection's rows.
      expect([...withheldKeysOf(addresses)].sort()).toEqual([
         "own_d",
         "own_e",
         "shared",
      ]);
   });

   it("counts a source the plan dropped before addressing toward a key's connections", () => {
      const addresses = planAddresses({
         tables: { z: table(z) },
         alsoKeyed: { a: table(a) },
         connectionDigests: { alpha: "fp", zeta: "fp" },
      });
      expect(() => planAddressOf({ addresses }, "z")).toThrow(
         /another connection/,
      );
   });
});

describe("two sources that differ by address but share a compiler key", () => {
   let restore: () => void;
   beforeAll(() => {
      restore = installSettings({
         env: { PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION: "true" },
      }).restore;
   });
   afterAll(() => restore());

   it("withholds both: Malloy files either's table under the one key", () => {
      const stored = fakeSource({
         name: "stored_a",
         sourceEntityId: "key",
         connectionName: "alpha",
         annotationFields: { storage: "lake" },
      });
      const plain = fakeSource({
         name: "plain_z",
         sourceEntityId: "key",
         connectionName: "zeta",
      });
      const addresses = planAddresses({
         tables: { s: table(stored), p: table(plain) },
         connectionDigests: { alpha: "fp", zeta: "fp" },
      });
      const withheld = withheldKeysOf(addresses);
      // Their addresses differ (one folds in its destination), so only the
      // compiler key is shared; both lose every key they had.
      expect(withheld.has("key")).toBe(true);
      expect(withheld.size).toBe(2);
      expect(typeof addresses.s).toBe("object");
      expect(typeof addresses.p).toBe("object");
   });
});

describe("a build over an upstream entry that names no connection", () => {
   const facts = (unread: boolean) => ({
      addressBySourceId: { up: "addr" },
      connectionsByAddress: { addr: ["wh"] },
      withheldKeys: new Set<string>(),
      digestSharedConnections: {
         has: (c: string) => c === "wh",
         unread: () => unread,
      },
   });
   const refusal = (unread: boolean) => {
      try {
         refuseUnprovenUpstreams(
            "down",
            [{ name: "up", sourceID: "up" }],
            { addr: { sourceEntityId: "addr", physicalTableName: "t" } },
            facts(unread),
         );
      } catch (err) {
         return err;
      }
      return undefined;
   };

   it("is refused, deterministically, when another connection shares its connection's digest", () => {
      const err = refusal(false);
      expect(err).toBeInstanceOf(UpstreamConnectionUnprovenError);
      expect(classifyBuildError(err)).toBe(false);
   });

   it("is refused retryably, saying so, when the cause is a digest that could not be read", () => {
      const err = refusal(true) as Error;
      expect(err).toBeInstanceOf(UpstreamConnectionUnprovenError);
      expect(classifyBuildError(err)).toBe(true);
      expect(err.message).toContain("could not be read");
   });
});
