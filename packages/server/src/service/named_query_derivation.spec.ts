// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source derived from a model-exported named query passes the query
 * boundary (#1161, changed in 0.27.0), as the named query itself does, and
 * every gate on the source behind the query still applies to it:
 * `#(authorize)` and `#(access_filter)` follow the named query back to its
 * base and read the caller's givens. When that base is hidden, a gate on it
 * cannot be applied through the derivation, so the query is denied.
 *
 * `base.malloy` declares the gated sources and a named query over each; the
 * root `index.malloy` is the surface and exports the queries, with or without
 * the sources behind them.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { NotQueryableError } from "../errors";
import { expectAccessDenied } from "../test_helpers/authorize_fixture";
import { GIVENS_FLAG, inlineRows } from "../test_helpers/gate_shape_fixtures";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../test_helpers/temp_package";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package_load/package_load_pool";
import { unrecordedAudit } from "./access_record";
import { QueryPrivileges } from "./model_query_request";

const ROWS = inlineRows(
   "select * from (values (1, 'o1'), (2, 'o1'), (3, 'o2')) as t(id, org_id)",
);

const BASE = `${GIVENS_FLAG}given: ORG :: string
given: ROLES :: string[]

#(authorize) 'analyst' in $ROLES
#(access_filter) org_id = $ORG
source: customers is ${ROWS} extend { measure: n is count() }

query: cust_q is customers -> { group_by: id, org_id }

#(authorize) 'analyst' in $ROLES
source: accounts is ${ROWS} extend { measure: n is count() }

query: acct_q is accounts -> { group_by: id, org_id }
`;

const PLAIN = `source: plain is ${ROWS}

query: plain_q is plain -> { group_by: id, org_id }
`;

const packageExporting = (names: string, base = BASE) => ({
   "publisher.json": JSON.stringify({ name: "named-query-derivation" }),
   "base.malloy": base,
   "index.malloy": `import "base.malloy"\nexport { ${names} }\n`,
});

const derived = (query: string) => `source: b is ${query} extend {}
run: b -> { group_by: id order_by: id }`;

const ANALYST = (org: string) => ({ ORG: org, ROLES: ["analyst"] });

beforeAll(async () => {
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
});
afterAll(async () => {
   await __setPackageLoadPoolForTests(null);
});

function runner(temp: () => LoadedTempPackage | undefined) {
   return async (query: string, givens: Record<string, GivenValue>) => {
      const model = temp()?.pkg.getModel("index.malloy");
      if (!model) throw new Error("no index.malloy");
      const { compactResult } = await model.runQuery(
         unrecordedAudit(),
         { query, givens },
         QueryPrivileges.none,
      );
      return compactResult as unknown as Array<Record<string, unknown>>;
   };
}

async function rejection(promise: Promise<unknown>): Promise<unknown> {
   return promise.then(
      () => undefined,
      (e: unknown) => e,
   );
}

describe("a source derived from an exported named query, its base exported too", () => {
   let temp: LoadedTempPackage | undefined;
   beforeAll(async () => {
      temp = await loadTempPackage(packageExporting("customers, cust_q"), {
         prefix: "publisher-nqd-",
      });
   });
   afterAll(async () => {
      await temp?.cleanup();
   });
   const run = runner(() => temp);

   it("passes the query boundary", async () => {
      expect(await run(derived("cust_q"), ANALYST("o1"))).toEqual([
         { id: 1 },
         { id: 2 },
      ]);
   });

   it("keeps the base's #(access_filter): another given reads other rows", async () => {
      expect(await run(derived("cust_q"), ANALYST("o2"))).toEqual([{ id: 3 }]);
   });

   it("keeps the base's #(authorize): a caller without the role is denied", async () => {
      await expectAccessDenied(
         run(derived("cust_q"), { ORG: "o1", ROLES: ["viewer"] }),
      );
   });

   it("keeps the givens required: a caller who supplies none is denied", async () => {
      await expectAccessDenied(run(derived("cust_q"), {}));
   });
});

describe("a source derived from an exported named query over a hidden source", () => {
   let temp: LoadedTempPackage | undefined;
   beforeAll(async () => {
      temp = await loadTempPackage(packageExporting("cust_q, acct_q"), {
         prefix: "publisher-nqd-",
      });
   });
   afterAll(async () => {
      await temp?.cleanup();
   });
   const run = runner(() => temp);

   it("fails closed on a gate on the hidden base: 403, never its rows", async () => {
      // A gate on a source no file publishes has nothing published to land on
      // through the query, so it cannot be applied and the query is denied
      // rather than run ungated: #(authorize) and #(access_filter) alike, and
      // whatever the caller's givens. The boundary admitted it: the refusal
      // is the gate's 403, not the boundary's 404.
      for (const query of ["acct_q", "cust_q"]) {
         await expectAccessDenied(run(derived(query), ANALYST("o1")));
         await expectAccessDenied(run(derived(query), {}));
      }
   });
});

describe("a source derived from an exported named query in an ungated model", () => {
   let temp: LoadedTempPackage | undefined;
   beforeAll(async () => {
      temp = await loadTempPackage(packageExporting("plain_q", PLAIN), {
         prefix: "publisher-nqd-",
      });
   });
   afterAll(async () => {
      await temp?.cleanup();
   });
   const run = runner(() => temp);

   it("passes the query boundary over a hidden source", async () => {
      expect(await run(derived("plain_q"), {})).toEqual([
         { id: 1 },
         { id: 2 },
         { id: 3 },
      ]);
   });

   it("still refuses a source derived from the hidden source itself", async () => {
      const err = await rejection(
         run("source: c is plain extend {}\nrun: c -> { group_by: id }", {}),
      );
      expect(err).toBeInstanceOf(NotQueryableError);
   });
});
