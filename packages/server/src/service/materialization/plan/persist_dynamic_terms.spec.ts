// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a given sits decides whether a source can be materialized and served
// per caller. Each case here pairs the
// classification with the BUILD SQL that justifies it: a position is admitted
// only when the given's value is provably absent from the artifact, so every
// admitted case asserts that absence rather than trusting the classifier's own
// account of it.
import type { FixedConnectionMap, PersistSource } from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import {
   compilePersistSources,
   duckdbTestConnections,
} from "../../../test_helpers/incremental_test_harness";
import { admitGivenPositions } from "./persist_dynamic_terms";

let connections: FixedConnectionMap;

beforeAll(() => {
   ({ connections } = duckdbTestConnections());
});

/**
 * A default on the given is deliberate throughout: without one the baked shapes
 * cannot compile at all (`Given 'ORG_ID' has no value and no default`), so the
 * refusals they exercise would be unreachable and the tests would pass for the
 * wrong reason.
 */
const HEAD = `##! experimental { persistence givens }
given:
  ORG_ID :: number is 1
source: raw is duckdb.sql("""SELECT * FROM (VALUES (1,7,'a'),(2,9,'b'),(1,8,'c')) AS t(org_id, user_id, s)""")
source: vis is duckdb.sql("""SELECT * FROM (VALUES (1,7),(2,9)) AS v(org_id, user_id)""")
source: scoped is raw extend { where: org_id = $ORG_ID }
`;

async function persistSource(body: string): Promise<PersistSource> {
   const { sources } = await compilePersistSources(
      connections,
      `${HEAD}\n${body}`,
   );
   const source = sources["p"];
   expect(source).toBeDefined();
   return source;
}

/** The build SQL, whitespace-collapsed, or the error persistence raised. */
async function buildSQL(source: PersistSource): Promise<string> {
   try {
      return (await source.getSQL()).replace(/\s+/g, " ");
   } catch (err) {
      return `THREW: ${err instanceof Error ? err.message : String(err)}`;
   }
}

describe("admitGivenPositions: positions that strip", () => {
   it("admits an extend-block where:, and the build carries no trace of it", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend { where: org_id = $ORG_ID }`,
      );
      // The assertion that makes the admission mean something: the value the
      // given would have taken is NOT in the artifact, so the rows are every
      // caller's and the term is the reader's to apply.
      expect(await buildSQL(source)).not.toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result).toEqual({
         ok: true,
         terms: [
            {
               code: "org_id = $ORG_ID",
               givens: ["ORG_ID"],
               columns: ["org_id"],
            },
         ],
      });
   });

   it("refuses a filter inherited through extend: only the persisted source's own declaration is re-applied at read", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is scoped extend { where: s != 'zzz' }`,
      );
      // The build still leaves the term out; what refuses is that the read
      // would not put it back.
      expect(await buildSQL(source)).not.toContain('org_id"=1');
      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         expect(result.reason).toBe("inherited_where_with_given");
         expect(result.detail).toContain("`where: org_id = $ORG_ID`");
         expect(result.detail).toContain(
            "move the given-reading `where:` onto the persisted source itself",
         );
      }
   });

   it("admits the term on the persisted source's own extend", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend { where: org_id = $ORG_ID }`,
      );
      expect(admitGivenPositions(source)).toEqual({
         ok: true,
         terms: [
            {
               code: "org_id = $ORG_ID",
               givens: ["ORG_ID"],
               columns: ["org_id"],
            },
         ],
      });
   });

   it("reports no terms for a source with only a static where:", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend { where: s = 'a' }`,
      );
      expect(admitGivenPositions(source)).toEqual({ ok: true, terms: [] });
   });
});

describe("admitGivenPositions: positions the build bakes", () => {
   it("refuses a given inside the persisted query, naming the value it baked", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { where: org_id = $ORG_ID; select: * }`,
      );
      // The refusal's justification, asserted rather than assumed: the
      // default's value IS in the artifact, so no read-time term can undo it.
      expect(await buildSQL(source)).toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) expect(result.reason).toBe("reads_given");
   });

   it("refuses a given in a group_by, which lands as a projected column", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { group_by: s, mine is org_id = $ORG_ID; aggregate: n is count() }`,
      );
      expect(await buildSQL(source)).toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) expect(result.reason).toBe("reads_given");
   });

   it("refuses a query over a given-scoped input source", async () => {
      // The shape `mz-storage/05-givens-refused` uses, and the reason it stays
      // refused after this change: the persisted QUERY reads the input's
      // filter, so the predicate is in the build and `filterList` is empty —
      // there is nothing left to re-apply at read.
      const source = await persistSource(
         `#@ persist name="p"
source: p is scoped -> { group_by: s; aggregate: n is count() }`,
      );
      expect(await buildSQL(source)).toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) expect(result.reason).toBe("reads_given");
   });
});

describe("admitGivenPositions: read-time positions outside the stripped terms", () => {
   // These are NOT in the build either — each case asserts that — so none is a
   // leak at build time, and the served copy keeps each as written, evaluated
   // per caller at read. They are classified `reads_given` because the source's
   // answer depends on the caller: an access input to the current-time check,
   // with no stripped terms on the plan. Serving them per caller is
   // persist_join_given_scoped_target.component.spec.ts.
   it("classifies a given in a declared dimension", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend { dimension: mine is org_id = $ORG_ID }`,
      );
      expect(await buildSQL(source)).not.toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         // One reason on every route; the detail names where the given sits.
         expect(result.reason).toBe("reads_given");
         expect(result.detail).toContain("the field 'mine' reads a given");
      }
   });

   it("classifies a given in a join's on: condition", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend {
  join_one: v is vis on v.user_id = user_id and v.org_id = $ORG_ID
}`,
      );
      expect(await buildSQL(source)).not.toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         expect(result.reason).toBe("reads_given");
         expect(result.detail).toContain("`on:` condition");
         // The alias the author wrote, not the joined source's `sql://` identity.
         expect(result.detail).toContain("'v'");
      }
   });

   it("classifies a given-scoped source joined through a refinement", async () => {
      const source = await persistSource(
         `#@ persist name="p"
source: p is raw -> { select: * } extend {
  join_one: v is (vis extend { where: org_id = $ORG_ID }) on v.user_id = user_id
}`,
      );
      expect(await buildSQL(source)).not.toContain('org_id"=1');

      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         expect(result.reason).toBe("reads_given");
         expect(result.detail).toContain("the source joined as 'v'");
         expect(result.detail).toContain("is itself scoped by a given");
      }
   });
});

describe("admitGivenPositions: a join to a given-scoped source", () => {
   // The per-user visibility idiom: a persisted source joins a grant table
   // scoped by the caller's givens. The join is not in the build, and the
   // database tier serves it per caller (hammer partitioned-mz/07, and
   // persist_join_given_scoped_target.component.spec.ts on DuckDB); the
   // source is classified `reads_given` because its answer depends on the
   // caller.
   const GRANTS = `
source: grants_raw is duckdb.sql("""SELECT * FROM (VALUES (1,7,'a'),(2,9,'b')) AS g(org_id, user_id, s)""")
#@ persist name="grants"
source: grants is grants_raw -> { select: * } extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}
`;
   const HEAD_USER = HEAD.replace(
      "ORG_ID :: number is 1",
      "ORG_ID :: number is 1\n  USER_ID :: number is 7",
   );

   async function persistSourceWithGrants(
      body: string,
   ): Promise<PersistSource> {
      const { sources } = await compilePersistSources(
         connections,
         `${HEAD_USER}${GRANTS}\n${body}`,
      );
      const source = sources["p"];
      expect(source).toBeDefined();
      return source;
   }

   for (const [what, body] of [
      ["a persisted grant table", `join_one: g is grants on s = g.s`, "grants"],
      [
         "a persisted grant table through a join_many",
         `join_many: g is grants on s = g.s`,
      ],
      [
         "a grant table persisted over a scoped extension",
         `join_one: g is user_grants on s = g.s`,
      ],
      [
         "a grant table that is not persisted",
         `join_one: g is live_grants on s = g.s`,
      ],
   ] as const) {
      it(`classifies a join to ${what} as reading a given`, async () => {
         const source = await persistSourceWithGrants(
            `source: org_grants is grants_raw -> { select: * } extend { where: org_id = $ORG_ID }
#@ persist name="user_grants"
source: user_grants is org_grants extend { where: user_id = $USER_ID }
source: live_grants is grants_raw -> { select: * } extend {
  where: user_id = $USER_ID
}
#@ persist name="p"
source: p is raw -> { select: * } extend {
  ${body}
}`,
         );
         // The join is not in the build: neither the grant table nor a
         // given's default reaches it.
         const sql = await buildSQL(source);
         expect(sql).not.toContain("AS g(org_id, user_id, s)");
         expect(sql).not.toContain('user_id"=7');
         const result = admitGivenPositions(source);
         expect(result).toEqual({
            ok: false,
            reason: "reads_given",
            detail:
               "the source joined as 'g' is itself scoped by a given, so " +
               "which of its rows join depends on the caller",
         });
      });
   }

   it("still names a dimension that reads a given itself beside the join", async () => {
      const source = await persistSourceWithGrants(
         `#@ persist name="p"
source: p is raw -> { select: * } extend {
  join_one: g is grants on s = g.s
  dimension: mine is g.s is not null or user_id = $USER_ID
}`,
      );
      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         expect(result.reason).toBe("reads_given");
         expect(result.detail).toContain("the field 'mine' reads a given");
      }
   });

   it("still names a given in the join's on: condition", async () => {
      const source = await persistSourceWithGrants(
         `#@ persist name="p"
source: p is raw -> { select: * } extend {
  join_one: g is grants on s = g.s and g.user_id = $USER_ID
}`,
      );
      const result = admitGivenPositions(source);
      expect(result.ok).toBe(false);
      if (!result.ok) {
         expect(result.reason).toBe("reads_given");
         expect(result.detail).toContain("`on:` condition");
      }
   });
});
