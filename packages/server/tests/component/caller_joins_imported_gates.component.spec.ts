// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A caller's join into an exported source whose gate is declared in a file
// the queried one reaches through imports. The queried file may hold another
// source of the same name, or no gate at all; the join answers to the gates of
// the sources it reads either way, and to a build's routing.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { internalErrorToHttpError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import {
   freshLoadPool,
   loadFixture,
} from "../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../src/test_helpers/settings_env";
import { heldModel } from "../../src/test_helpers/spec_environment";

const FLAGS = "##! experimental { givens composite_sources persistence }\n";
const CSV = "id,name,region,secret\n1,a,US,S1\n2,b,EU,S2\n";
const RAW = `${FLAGS}given: GROUPS :: string[]
#(authorize) 'ok' in $GROUPS
source: people is duckdb.table('t.csv') extend { dimension: hsecret is secret }
#(access_filter) region in $GROUPS
source: sales is duckdb.table('t.csv')
source: openp is duckdb.table('t.csv')
`;
const HR = `${FLAGS}import "raw.malloy"
query: headcount is people -> { group_by: id, hsecret }
query: sales_by is sales -> { group_by: id, region }
query: open_q is openp -> { group_by: id, region }
source: pc is compose(people, openp)
source: author_joined is openp extend { join_one: p is people on id = p.id }
export { headcount, sales_by, open_q, pc, author_joined }
`;
const PLAIN = "source: plain is duckdb.table('t.csv')\n";

const join = (source: string, field: string, from = "plain") =>
   `run: ${from} extend { join_one: j is ${source} on id = j.id } -> { group_by: id, v is j.${field} }`;

type Loaded = Awaited<ReturnType<typeof loadFixture>>;

/** The rows by id, or the status the query is refused with. */
async function answer(
   pkg: Loaded["pkg"],
   model: string,
   query: string,
   groups?: string[],
): Promise<unknown> {
   try {
      const { compactResult } = await (await heldModel(pkg, model))!.runQuery(
         unrecordedAudit(),
         { query, givens: groups ? { GROUPS: groups } : {} },
         QueryPrivileges.of({}),
      );
      return (compactResult as unknown as { id: unknown; v: unknown }[])
         .sort((a, b) => Number(a.id) - Number(b.id))
         .map((row) => row.v);
   } catch (error) {
      return internalErrorToHttpError(error as Error, { log: false }).status;
   }
}

let restore: () => void;
const fixtures: Loaded[] = [];
/** A fixture disposed after the suite, whatever its test did. */
async function load(files: Record<string, string>): Promise<Loaded> {
   const loaded = await loadFixture(files);
   fixtures.push(loaded);
   return loaded;
}
beforeAll(async () => {
   ({ restore } = installSettings({ env: {} }));
   await freshLoadPool();
});
afterAll(async () => {
   for (const fixture of fixtures) await fixture.dispose();
   restore();
   await freshLoadPool();
});

describe("the queried file holds an ungated source of the gated one's name", () => {
   let pkg: Loaded["pkg"];
   beforeAll(async () => {
      ({ pkg } = await load({
         "t.csv": CSV,
         "raw.malloy": RAW,
         "hr.malloy": HR,
         "directory.malloy": `source: people is duckdb.table('t.csv') extend { accept: id, name }
source: sales is duckdb.table('t.csv') extend { accept: id, name }
${PLAIN}`,
         "main.malloy": `${FLAGS}import "hr.malloy"
import "directory.malloy"
import { locked is people, openp, GROUPS } from "raw.malloy"
`,
      }));
   });

   it("refuses a join whose row filter it cannot place", async () => {
      expect(
         await answer(pkg, "main.malloy", join("sales_by", "region"), ["US"]),
      ).toBe(403);
   });

   it("decides the lock of a source it holds under another name", async () => {
      const query = join("pc", "hsecret");
      expect(await answer(pkg, "main.malloy", query, ["no"])).toBe(403);
      expect(await answer(pkg, "main.malloy", query, ["ok"])).toEqual([
         "S1",
         "S2",
      ]);
   });

   it("admits a join to the ungated source of that name", async () => {
      expect(
         await answer(pkg, "main.malloy", join("people", "name"), ["no"]),
      ).toEqual(["a", "b"]);
   });
});

describe("the queried file declares no gate itself", () => {
   let pkg: Loaded["pkg"];
   beforeAll(async () => {
      ({ pkg } = await load({
         "t.csv": CSV,
         "raw.malloy": RAW,
         "hr.malloy": HR,
         "main.malloy": `import "hr.malloy"\n${PLAIN}`,
      }));
   });

   for (const [source, field] of [
      ["headcount", "hsecret"],
      ["sales_by", "region"],
      ["pc", "hsecret"],
   ]) {
      it(`refuses a join to ${source}, as running it is refused`, async () => {
         expect(
            await answer(
               pkg,
               "main.malloy",
               `run: ${source} -> { group_by: id, v is ${field} }`,
            ),
         ).toBe(403);
         expect(await answer(pkg, "main.malloy", join(source, field))).toBe(
            403,
         );
         expect(
            await answer(
               pkg,
               "main.malloy",
               `source: mine is ${source} extend { dimension: z is 1 }\n${join("mine", field)}`,
            ),
         ).toBe(403);
      });
   }

   it("admits a join that reads no gated source", async () => {
      expect(
         await answer(pkg, "main.malloy", join("open_q", "region")),
      ).toEqual(["US", "EU"]);
   });

   it("admits a join to a source whose author joined a gated one", async () => {
      expect(
         await answer(pkg, "main.malloy", join("author_joined", "name")),
      ).toEqual(["a", "b"]);
   });
});

describe("no file of the package declares a gate", () => {
   it("admits a join over an unexported source whose name the queried file reuses", async () => {
      const { pkg } = await load({
         "t.csv": CSV,
         "raw.malloy": "source: orders is duckdb.table('t.csv')\n",
         "totals.malloy": `import "raw.malloy"
query: totals is orders -> { group_by: id, region }
export { totals }
`,
         "index.malloy": `import "totals.malloy"
source: orders is duckdb.table('t.csv') extend { accept: id, name }
${PLAIN}export { totals, orders, plain }
`,
      });
      expect(
         await answer(pkg, "index.malloy", join("totals", "region")),
      ).toEqual(["US", "EU"]);
   });
});

describe("a stored source joined to one gated through an unexported source", () => {
   it("answers as before the build", async () => {
      const loaded = await load({
         "t.csv": CSV,
         "defs.malloy": `${RAW}#(materialize)
source: fact is duckdb.table('t.csv') -> { select: id, name }
source: pc is compose(people, openp)
query: sales_by is sales -> { group_by: id, region }
`,
         "index.malloy": `${FLAGS}import "defs.malloy"\nexport { fact, pc, sales_by }`,
      });
      const cases: [string, string[], unknown][] = [
         [join("pc", "hsecret", "fact"), ["no"], 403],
         [join("pc", "hsecret", "fact"), ["ok"], ["S1", "S2"]],
         [join("sales_by", "region", "fact"), ["US"], ["US", null]],
      ];
      for (const [query, groups, expected] of cases) {
         expect(
            await answer(loaded.pkg, "index.malloy", query, groups),
         ).toEqual(expected);
      }
      const bound = await loaded.bind({});
      expect(bound.built).toHaveLength(1);
      for (const [query, groups, expected] of cases) {
         expect(await answer(bound.pkg, "index.malloy", query, groups)).toEqual(
            expected,
         );
      }
   });
});
