// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source derived from a model-exported named query passes the query
 * boundary (#1161, changed in 0.27.0), as the named query itself does, and
 * every gate on the source behind the query still applies to it:
 * `#(authorize)` and `#(access_filter)` follow the named query back to its
 * base and read the caller's givens, whether or not that base is exported.
 * `run: q -> {…}` is admitted the same way. Gates follow the derivation, never
 * a join: a join still cannot reach a source the surface hides.
 *
 * `base.malloy` declares the gated sources and a named query over each; the
 * root `index.malloy` is the surface and exports the queries, with or without
 * the sources behind them.
 */
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import type { GivenValue, SourceDef } from "@malloydata/malloy";
import {
   AccessDeniedError,
   NotQueryableError,
   QueryCompileError,
} from "../../errors";
import { expectAccessDenied } from "../../test_helpers/authorize_fixture";
import { governorOf } from "../../test_helpers/governor";
import {
   GIVENS_FLAG,
   inlineRows,
} from "../../test_helpers/gate_shape_fixtures";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "./model_query_request";

const ROWS = inlineRows(
   "select * from (values (1, 'o1'), (2, 'o1'), (3, 'o2')) as t(id, org_id)",
);

const BASE = `${GIVENS_FLAG}given: ORG :: string
given: ROLES :: string[]

#(authorize) 'analyst' in $ROLES
#(access_filter) org_id = $ORG
source: customers is ${ROWS} extend {
   measure: n is count()
   dimension: secret is concat('s', org_id)
   view: v_secret is { group_by: secret }
}

query: cust_q is customers -> { group_by: id, org_id }

#(authorize) 'analyst' in $ROLES
source: accounts is ${ROWS} extend { measure: n is count() }

query: acct_q is accounts -> { group_by: id, org_id }
`;

// A gated model whose surface exports only the named queries: the sources
// behind them are hidden. `plain` is ungated; `slim_q` drops the filter field.
const HIDDEN_BASES = `${BASE}
#(access_filter) org_id = $ORG
source: filtered is ${ROWS}

query: filt_q is filtered -> { group_by: id, org_id }
query: slim_q is filtered -> { group_by: id }

source: plain is ${ROWS} extend { dimension: secret is concat('s', org_id) }

query: plain_q is plain -> { group_by: id, org_id }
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

   it("keeps the plain denial when the text itself rebinds the filter's field", async () => {
      // One query would be refused too, so that is not the advice.
      const rebound =
         "customers extend { rename: org is org_id } extend { dimension: org_id is 'o1' } -> { group_by: id }";
      for (const query of [
         `source: b is ${rebound}\nrun: b -> { group_by: id }`,
         `run: ${rebound} -> { group_by: id }`,
      ]) {
         const err = (await rejection(
            run(query, ANALYST("o1")),
         )) as AccessDeniedError;
         expect(err.message).toBe('Access denied for source "customers".');
         expect(err.rewriteAsOneQuery).toBe(false);
      }
   });

   it("keeps the givens required: a caller who supplies none is denied", async () => {
      await expectAccessDenied(run(derived("cust_q"), {}));
   });
});

describe("a caller's join to a source whose output drops the filter's field", () => {
   let temp: LoadedTempPackage | undefined;
   beforeAll(async () => {
      temp = await loadTempPackage(
         packageExporting("customers, slim_q, filt_q", HIDDEN_BASES),
         { prefix: "publisher-nqd-" },
      );
   });
   afterAll(async () => {
      await temp?.cleanup();
   });
   const run = runner(() => temp);
   const joined = (declared: string) =>
      `${declared}\nrun: customers extend { join_cross: b } -> { group_by: id is b.id; order_by: id }`;

   for (const declared of [
      "source: b is customers -> { group_by: id }",
      "query: q is customers -> { group_by: id }\nsource: b is q extend {}",
   ]) {
      it(`answers with the filtered rows: ${declared.split("\n")[0]}`, async () => {
         const query = joined(declared);
         expect(await run(query, ANALYST("o1"))).toEqual([
            { id: 1 },
            { id: 2 },
         ]);
         expect(await run(query, ANALYST("o2"))).toEqual([{ id: 3 }]);
         await expectAccessDenied(run(query, { ROLES: ["analyst"] }));
      });
   }

   it("is the query boundary's 404 over a named query whose base is hidden, dropped field or not", async () => {
      for (const query of ["slim_q", "filt_q"]) {
         expect(
            await rejection(
               run(joined(`source: b is ${query} extend {}`), ANALYST("o1")),
            ),
         ).toBeInstanceOf(NotQueryableError);
      }
   });
});

describe("an exported named query over a hidden source, run further", () => {
   let temp: LoadedTempPackage | undefined;
   beforeAll(async () => {
      temp = await loadTempPackage(
         packageExporting(
            "cust_q, acct_q, filt_q, slim_q, plain_q",
            HIDDEN_BASES,
         ),
         { prefix: "publisher-nqd-" },
      );
   });
   afterAll(async () => {
      await temp?.cleanup();
   });
   const run = runner(() => temp);
   const further = (query: string) =>
      `run: ${query} -> { group_by: id order_by: id }`;

   it("keeps the hidden base's #(access_filter): the given scopes the rows", async () => {
      for (const shape of [derived, further]) {
         expect(await run(shape("filt_q"), ANALYST("o1"))).toEqual([
            { id: 1 },
            { id: 2 },
         ]);
         expect(await run(shape("cust_q"), ANALYST("o2"))).toEqual([{ id: 3 }]);
      }
   });

   it("keeps the hidden base's #(authorize): a caller without the role is denied", async () => {
      for (const shape of [derived, further]) {
         expect(await run(shape("acct_q"), ANALYST("o1"))).toHaveLength(3);
         await expectAccessDenied(
            run(shape("acct_q"), { ORG: "o1", ROLES: ["viewer"] }),
         );
      }
   });

   it("keeps the hidden base's givens required: a caller who supplies none is denied", async () => {
      for (const shape of [derived, further]) {
         await expectAccessDenied(run(shape("cust_q"), {}));
         await expectAccessDenied(run(shape("acct_q"), {}));
      }
   });

   it("admits an ungated hidden base in a gated model, with no givens", async () => {
      for (const shape of [derived, further]) {
         expect(await run(shape("plain_q"), {})).toEqual([
            { id: 1 },
            { id: 2 },
            { id: 3 },
         ]);
      }
   });

   it("filters on the base, so a relabelled output column cannot choose the rows", async () => {
      const relabelled = `query: lbl is filt_q -> { group_by: id, org_id is 'o2' }
source: b is lbl extend {}
run: b -> { group_by: id order_by: id }`;
      expect(await run(relabelled, ANALYST("o1"))).toEqual([
         { id: 1 },
         { id: 2 },
      ]);
   });

   it("denies a derivation whose output drops the access-filter field", async () => {
      // The filter has no field to land on in the derived source, so it is
      // refused rather than run unfiltered.
      await expectAccessDenied(run(derived("slim_q"), ANALYST("o1")));
   });

   it("says to write the steps as one query, and names nothing hidden", async () => {
      const denial = async (givens: Record<string, GivenValue>) =>
         (await rejection(run(derived("slim_q"), givens))) as AccessDeniedError;
      const err = await denial(ANALYST("o1"));
      expect(err.rewriteAsOneQuery).toBe(true);
      expect(err.message).toContain('source "b"');
      expect(err.message).toContain("Write the steps as one query");
      expect(err.message).not.toMatch(/filtered|org_id|ORG/);
      // The rows the caller asked for, or none, get the same answer.
      expect((await denial(ANALYST("nobody"))).message).toBe(err.message);
      // What it says to do answers, still filtered.
      expect(await run(further("slim_q"), ANALYST("o1"))).toEqual([
         { id: 1 },
         { id: 2 },
      ]);
      // A given the gate reads is missing: the denial any query of it gets.
      const missing = await denial({ ROLES: ["analyst"] });
      expect(missing.rewriteAsOneQuery).toBe(false);
      expect(missing.message).toBe(
         (
            (await rejection(
               run(further("slim_q"), { ROLES: ["analyst"] }),
            )) as Error
         ).message,
      );
   });

   it("keeps the plain denial for a source the request's text does not declare", async () => {
      // No model source reaches this message today, so the executed source is
      // given a model file's location: its name could be a hidden one.
      const governor = governorOf(temp!.pkg.getModel("index.malloy")!);
      type Resolved = { struct?: SourceDef };
      const target = governor as unknown as {
         resolveRunTargetStruct(runnable: unknown): Promise<Resolved>;
      };
      const original = target.resolveRunTargetStruct.bind(governor);
      const spy = spyOn(target, "resolveRunTargetStruct").mockImplementation(
         async (runnable) => {
            const resolved = await original(runnable);
            const at = resolved.struct?.location;
            if (!resolved.struct || !at) return resolved;
            return {
               ...resolved,
               struct: {
                  ...resolved.struct,
                  location: { ...at, url: testFileURL("pkg", "base.malloy") },
               } as SourceDef,
            };
         },
      );
      try {
         const err = (await rejection(
            run(derived("slim_q"), ANALYST("o1")),
         )) as AccessDeniedError;
         expect(spy).toHaveBeenCalled();
         expect(err.message).toBe('Access denied for source "filtered".');
         expect(err.rewriteAsOneQuery).toBe(false);
      } finally {
         spy.mockRestore();
      }
   });

   it("refuses a refinement of the query's own stage, which would read the hidden source's fields", async () => {
      // `q + { … }` refines q's stage against the base, unlike `q -> { … }`,
      // so it could name any field or view the surface hides. Exporting a
      // query publishes its result, not its base: the boundary's 404.
      const refused: Array<[string, boolean]> = [];
      for (const [query, givens] of [
         ["run: cust_q + { group_by: secret }", ANALYST("o1")],
         ["run: cust_q + v_secret", ANALYST("o1")],
         ["run: plain_q + { group_by: secret }", {}],
         [
            "source: b is cust_q + { group_by: secret } extend {}\nrun: b -> { group_by: secret }",
            ANALYST("o1"),
         ],
         [
            "source: b is plain_q + { group_by: secret } extend {}\nrun: b -> { group_by: secret }",
            {},
         ],
         [
            "query: r is plain_q\nsource: b is r + { group_by: secret } extend {}\nrun: b -> { group_by: secret }",
            {},
         ],
      ] as const) {
         const err = await rejection(run(query, givens));
         refused.push([query, err instanceof NotQueryableError]);
      }
      expect(refused.filter(([, ok]) => !ok)).toEqual([]);
   });

   it("never lets a join reach the hidden source", async () => {
      const err = await rejection(
         run(
            `source: b is plain_q extend { join_one: f is filtered on f.id = id }
run: b -> { group_by: f.org_id }`,
            ANALYST("o1"),
         ),
      );
      // Query text compiles against the published surface, where the hidden
      // source is no name at all.
      expect(err).toBeInstanceOf(QueryCompileError);
      expect(String(err)).toContain("undefined object 'filtered'");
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
