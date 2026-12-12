// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Discovery under a lock must agree with the query route. For every secure
 * given value below, a source is hidden from discovery exactly when
 * `assertAuthorized` (the query route's lock) refuses the caller, including
 * values of the wrong type, which the query route never admits. Plain givens,
 * row filters and an absent `givens` hide nothing.
 */
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { AccessDeniedError } from "../errors";
import {
   loadAuthorizeModel,
   type LoadedAuthorizeModel,
} from "../test_helpers/authorize_fixture";
import {
   lockedForCaller,
   refusalForCaller,
   UnpublishedSourceError,
} from "./discovery_lock";
import { QueryGovernor } from "./governance/query_governor";

const MODEL = `##! experimental.givens
#(secure)
given: G :: string
#(secure)
given: L :: string[]
given: MODE :: string[]

#(authorize) '5' = $G
source: eq5 is duckdb.table('customers')

#(authorize) 'admin' = $G
source: eq_admin is duckdb.table('customers')

#(authorize) 'admin' in $L
source: in_admin is duckdb.table('customers')

#(authorize) '1' in $L
source: in_1 is duckdb.table('customers')

source: inherited is eq_admin extend {}

#(authorize) false
source: vault is duckdb.table('customers')

#(access_filter) region in $L
source: rows is duckdb.table('customers')

source: open is duckdb.table('customers')

#(authorize) 'debug' in $MODE
source: plain is duckdb.table('customers')

#(authorize) 'admin' in $L and 'debug' in $MODE
source: mixed is duckdb.table('customers')
`;

let loaded: LoadedAuthorizeModel;

beforeAll(async () => {
   loaded = await loadAuthorizeModel(MODEL);
   expect(loaded.error).toBeUndefined();
});

afterAll(async () => {
   await loaded.cleanup();
});

async function hidden(
   source: string,
   givens: Record<string, unknown>,
): Promise<boolean> {
   const locked = await lockedForCaller(
      loaded.model,
      [source],
      givens as Record<string, GivenValue>,
   );
   return locked.has(source);
}

async function queryDenied(
   source: string,
   givens: Record<string, unknown>,
): Promise<boolean> {
   try {
      await loaded.model.assertAuthorized(
         source,
         givens as Record<string, GivenValue>,
      );
      return false;
   } catch (error) {
      if (error instanceof AccessDeniedError) return true;
      throw error;
   }
}

describe("discovery and the query route decide a lock the same way", () => {
   const rows: Array<[string, Record<string, unknown>, boolean]> = [
      // Mis-typed secure givens: the query route cannot decide them.
      ["eq5", { G: 5 }, true],
      ["eq_admin", { G: ["admin"] }, true],
      ["in_admin", { L: "admin" }, true],
      ["in_1", { L: [1] }, true],
      ["inherited", { G: ["admin"] }, true],
      // Well-typed.
      ["eq5", { G: "5" }, false],
      ["eq5", { G: "6" }, true],
      ["eq_admin", { G: "admin" }, false],
      ["eq_admin", { G: "Admin" }, true],
      ["in_admin", { L: ["x", "admin"] }, false],
      ["in_admin", { L: [] }, true],
      ["in_1", { L: ["1"] }, false],
      ["inherited", { G: "admin" }, false],
      // A secure given the trusted tier did not supply.
      ["eq_admin", { MODE: ["debug"] }, true],
      ["vault", { G: "admin" }, true],
      // Row filters scope rows, not schema; no gate admits.
      ["rows", { L: ["nowhere"] }, false],
      ["open", { G: "x" }, false],
   ];
   for (const [source, givens, expected] of rows) {
      it(`${source} with ${JSON.stringify(givens)}`, async () => {
         expect(await queryDenied(source, givens)).toBe(expected);
         expect(await hidden(source, givens)).toBe(expected);
      });
   }
});

describe("discovery decides on secure givens only", () => {
   it("hides nothing with no givens", async () => {
      const locked = await lockedForCaller(
         loaded.model,
         ["eq_admin", "vault"],
         undefined,
      );
      expect(locked.size).toBe(0);
   });

   it("never hides on a plain given, and judges a mixed lock on its secure terms", async () => {
      expect(await hidden("plain", { G: "x" })).toBe(false);
      expect(await hidden("mixed", { L: ["admin"] })).toBe(false);
      expect(await hidden("mixed", { L: ["other"], MODE: ["debug"] })).toBe(
         true,
      );
   });
});

describe("discovery when the gates could not be read", () => {
   it("hides every source, locked or not, and reports the model as gated", async () => {
      const compute = spyOn(
         QueryGovernor.prototype as unknown as {
            computeEntryPointGatesBySource: () => unknown;
         },
         "computeEntryPointGatesBySource",
      ).mockImplementation(() => {
         throw new Error("gate walk failed");
      });
      let broken: LoadedAuthorizeModel | undefined;
      try {
         broken = await loadAuthorizeModel(MODEL);
         expect(broken.error).toBeUndefined();
         const locked = await lockedForCaller(
            broken.model,
            ["eq_admin", "open"],
            { G: "admin" } as Record<string, GivenValue>,
         );
         expect([...locked].sort()).toEqual(["eq_admin", "open"]);
         const governor = (
            broken.model as unknown as { governor: QueryGovernor }
         ).governor;
         expect(governor.declaresAnyGate()).toBe(true);
      } finally {
         compute.mockRestore();
         await broken?.cleanup();
      }
   });
});

describe("the unpublished-source refusal", () => {
   // A judge that locks `secret` for every caller holding givens.
   const judge = {
      lockOutcome: async (name: string) =>
         name === "secret" ? "deny" : "admit",
   };
   const bare = () =>
      new UnpublishedSourceError(
         "nope",
         "index.malloy",
         ["orders", "secret"],
         judge,
      );

   it("names no published source as thrown, so a path that skips the caller's narrowing leaks none", () => {
      const error = bare();
      expect(error.message).toBe(
         "No published source named 'nope' in index.malloy.",
      );
      expect(JSON.stringify(error)).not.toContain("orders");
      expect(JSON.stringify(error)).not.toContain("secret");
   });

   it("lists only what the caller's discovery shows once narrowed", async () => {
      expect(
         ((await refusalForCaller(bare(), { G: "x" })) as Error).message,
      ).toBe(
         "No published source named 'nope' in index.malloy. " +
            "Published sources: orders. Fix: query one of those.",
      );
      expect(
         ((await refusalForCaller(bare(), undefined)) as Error).message,
      ).toBe(
         "No published source named 'nope' in index.malloy. " +
            "Published sources: orders, secret. Fix: query one of those.",
      );
   });
});
