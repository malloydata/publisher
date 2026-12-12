// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy of a package with a root materialization reads each
 * source's parent from what the load worker shipped. A root source has no
 * parent, which the worker records as `null`, and the main thread does not
 * parse its file again to find that out.
 *
 * Through a real package (plan, build, bind, the served copy's compile), on
 * DuckDB.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import * as parseTree from "../../src/service/malloy_adapter/parse_tree";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const FILES = {
   "deals.csv": "deal_id,region,amt\n1,a,10\n2,b,20\n3,a,30\n",
   "m.malloy": `##! experimental { persistence }
#(materialize) name="root_tbl"
source: root is duckdb.table('deals.csv') -> { select: * }
`,
};

const QUERY =
   "run: root -> { group_by: region; aggregate: c is count(); order_by: region }";

describe("a bound root materialization", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;
   let parses: Mock<typeof parseTree.parseFile> | undefined;
   let parsedFiles: string[] = [];
   let served: Outcome | undefined;
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture(FILES);
      parses = spyOn(parseTree, "parseFile");
      fixture = await loader.bind();
      served = await fixture.run("m.malloy", QUERY);
      parsedFiles = parses.mock.calls.map((c) => String(c[1]));
   }, 600_000);
   afterAll(async () => {
      parses?.mockRestore();
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("is served from its table", () => {
      expect(fixture?.buildErrors).toEqual({});
      expect(
         served && "answer" in served ? served.answer.servedBy : served,
      ).toBe("materialized");
   });

   it("parses no file on the main thread", () => {
      expect(parsedFiles).toEqual([]);
   });
});
