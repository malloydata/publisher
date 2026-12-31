// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * #1497: a source that extends another and writes no annotation of its own
 * is compiled with the parent's notes copied into its own `blockNotes`, so
 * the package index read the parent's `#(doc)` as the child's. Compiled from
 * a real model, not a hand-built def, since only the compiler copies them.
 */

import { describe, expect, it } from "bun:test";
import {
   compileModelFiles,
   storeServing,
} from "../../test_helpers/get_context_join_fixture";
import { getPackageIndex } from "./package_entities";

const MODEL_TEXT = `
#(doc) Every order, one row each.
source: parent is duckdb.sql("select 1 as id, 'open' as status")

source: child_bare is parent

source: child_undocumented is parent extend {
  where: status = 'open'
}

#(doc) Open orders only.
source: child_documented is parent extend {
  where: status = 'open'
}

# label="Tagged"
source: child_tagged is parent extend { where: status = 'open' }

#(doc) Shared by both.
source:
  first_of_two is duckdb.sql("select 1 as id")
  // a comment between the two
  second_of_two is duckdb.sql("select 2 as id")

#(doc) Shared by a comma.
source: comma_a1 is duckdb.sql("select 1 as id"), comma_a2 is duckdb.sql("select 2 as id")

#(doc) Shared across a block comment.
source:
  block_b1 is duckdb.sql("select 1 as id")
  /* a block comment
     between the two */
  block_b2 is duckdb.sql("select 2 as id")

#(doc) Shared by three.
source:
  three_a is duckdb.sql("select 1 as id")
  three_b is duckdb.sql("select 2 as id")
  three_c is duckdb.sql("select 3 as id")

#(doc) Commented parent.
source: commented_parent is duckdb.sql("select 1 as id")
// /*
source: unrelated is duckdb.sql("select 2 as id")
// */
  commented_child is commented_parent
`;

describe.each([
   ["", ""],
   [", after emojis", `// ${"\u{1F4C8}".repeat(12)}`],
])("a source's own #(doc) in the package index (#1497)%s", (_, head) => {
   async function docs(): Promise<Map<string, string | undefined>> {
      const { pkg } = await compileModelFiles({
         "m.malloy": head + MODEL_TEXT,
      });
      const index = await getPackageIndex(
         new WeakMap(),
         storeServing(pkg),
         "env",
         "pkg",
      );
      const out = new Map<string, string | undefined>();
      for (const e of index.byId.values()) {
         if (e.kind === "source") out.set(e.name, e.doc);
      }
      return out;
   }

   it("does not report the parent's doc on a child that writes none", async () => {
      const d = await docs();
      expect(d.get("parent")).toBe("Every order, one row each.");
      expect(d.get("child_bare")).toBe("");
      expect(d.get("child_undocumented")).toBe("");
      expect(d.get("child_tagged")).not.toContain("Every order");
   });

   it("reads a block-comment opener inside a line comment as part of it", async () => {
      // `// /*` … `// */` are two line comments, not a block: `unrelated`
      // starts a statement between the parent's note and `commented_child`.
      const d = await docs();
      expect(d.get("commented_parent")).toBe("Commented parent.");
      expect(d.get("commented_child")).toBe("");
   });

   it("reports a child's own doc", async () => {
      expect((await docs()).get("child_documented")).toBe("Open orders only.");
   });

   it("gives a note above a statement defining several sources to each", async () => {
      const d = await docs();
      expect(d.get("first_of_two")).toBe("Shared by both.");
      expect(d.get("second_of_two")).toBe("Shared by both.");
   });

   it("gives it to the third of three, past the second's definition", async () => {
      const d = await docs();
      expect(d.get("three_a")).toBe("Shared by three.");
      expect(d.get("three_b")).toBe("Shared by three.");
      expect(d.get("three_c")).toBe("Shared by three.");
   });

   it("gives it to each across a comma or a block comment between them", async () => {
      const d = await docs();
      expect(d.get("comma_a1")).toBe("Shared by a comma.");
      expect(d.get("comma_a2")).toBe("Shared by a comma.");
      expect(d.get("block_b1")).toBe("Shared across a block comment.");
      expect(d.get("block_b2")).toBe("Shared across a block comment.");
   });
});
