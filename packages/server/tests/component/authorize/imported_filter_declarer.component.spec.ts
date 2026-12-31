// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An inherited `#(access_filter)` reached through an IMPORT is proven against
 * the source that wrote it, even when the import brings in only a derivation
 * of that source. An unannotated derivation carries its base's note objects as
 * its own, so in a compile that imported the derivation without its base, the
 * earliest source holding the note was the derivation itself, and the bind
 * proof compared it with itself. The writer is now read from the note file's
 * own compile.
 *
 * `org_id` and `owner` differ on every row: bound, GROUPS [1] is ids 1 and 2;
 * misbound to `owner`, ids 2 and 3. The `k` chain uses columns `a` and `b`: a
 * nearer own filter on `k` (= `b`) replaces the farther one (`k` = `a`), and
 * `e_src` defines `k` as `a` again.
 *
 * Loaded through `Package.create`, which wires each model's sibling resolver.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { AccessDeniedError } from "../../../src/errors";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   createTempModel,
   loadTempPackage,
   type LoadedTempPackage,
} from "../../../src/test_helpers/temp_package";
import { heldModel } from "../../../src/test_helpers/spec_environment";

const rowsSql = (cols: string) => `duckdb.sql("""
   select * from (values
      (1, 1, 2, 'a'),
      (2, 1, 1, 'b'),
      (3, 2, 1, 'c'),
      (4, 2, 2, 'd')
   ) as t(${cols})
""")`;

const A = `##! experimental.givens
#(secure)
given: GROUPS :: number[]
given: ROLE :: string

#(access_filter) org_id in $GROUPS
source: g is ${rowsSql("id, org_id, owner, val")} extend { measure: n is count() }
source: plain is g extend {}
source: redef_same is g extend { except: org_id } extend { rename: org_id is owner }
#(doc) has its own note
source: redef_doc is g extend { except: org_id } extend { rename: org_id is owner }

#(authorize) 'analyst' = $ROLE
source: locked_redef is redef_same extend {}
#(authorize) 'analyst' = $ROLE
source: lock_mid is redef_same extend {}
source: inh is lock_mid extend {}

#(access_filter) k in $GROUPS
source: far is ${rowsSql("id, a, b, val")} extend { dimension: k is a }
source: near0 is far extend { except: k } extend { dimension: k is b }
#(access_filter) k in $GROUPS
source: near is near0 extend {}
source: e_src is near extend { except: k } extend { dimension: k is a }
#(authorize) 'analyst' = $ROLE
source: e_locked is e_src extend {}
`;

const B = `##! experimental.givens
import "a.malloy"
source: redef_other is g extend { except: org_id } extend { rename: org_id is owner }
`;

const FILES: Record<string, string> = {
   "a.malloy": A,
   "b.malloy": B,
   "min.malloy": `##! experimental.givens
import { GROUPS, ROLE, redef_same } from "a.malloy"
`,
   "named.malloy": `##! experimental.givens
import { GROUPS, ROLE, redef_same, locked_redef, inh, e_src, e_locked } from "a.malloy"
#(authorize) 'analyst' = $ROLE
source: m_locked is redef_same extend {}
`,
   "renamed.malloy": `##! experimental.givens
import { GROUPS, ROLE, x is redef_same, y is e_src, z is locked_redef } from "a.malloy"
#(authorize) 'analyst' = $ROLE
source: m_locked is x extend {}
`,
   "whole.malloy": `##! experimental.givens
import "a.malloy"
`,
   "with_base.malloy": `##! experimental.givens
import { GROUPS, ROLE, g, redef_same } from "a.malloy"
`,
   "doc.malloy": `##! experimental.givens
import { GROUPS, ROLE, redef_doc } from "a.malloy"
`,
   "other.malloy": `##! experimental.givens
import { redef_other } from "b.malloy"
import { GROUPS, ROLE } from "a.malloy"
`,
   // The rebinding derivation under the name of the filter's writer.
   "alias_writer.malloy": `##! experimental.givens
import { GROUPS, ROLE, g is redef_same } from "a.malloy"
#(authorize) 'analyst' = $ROLE
source: alias_locked is g extend {}
`,
   // The writer renamed; the writer and the derivation swapped by name.
   "alias_base.malloy": `##! experimental.givens
import { GROUPS, ROLE, base is g, redef_same } from "a.malloy"
`,
   "swapped.malloy": `##! experimental.givens
import { GROUPS, ROLE, redef_same is g, g is redef_same } from "a.malloy"
`,
   "controls.malloy": `##! experimental.givens
import { GROUPS, ROLE, plain, near } from "a.malloy"
#(authorize) 'analyst' = $ROLE
source: m_plain_locked is plain extend {}
`,
};

const G: Record<string, GivenValue> = { GROUPS: [1], ROLE: "analyst" };
const q = (s: string) => `run: ${s} -> { group_by: id; order_by: id }`;

let loaded: LoadedTempPackage;

beforeAll(async () => {
   loaded = await loadTempPackage(FILES, { name: "imported-filter" });
});

afterAll(async () => {
   await loaded?.cleanup();
});

async function run(file: string, source: string) {
   const model = await heldModel(loaded.pkg, file);
   if (!model) throw new Error(`${file} did not load`);
   return model.runQuery(
      unrecordedAudit(),
      { query: q(source), filterParams: {}, givens: G },
      QueryPrivileges.of({ bypassFilters: true }),
   );
}

async function expectDenied(file: string, source: string): Promise<void> {
   await expect(run(file, source)).rejects.toBeInstanceOf(AccessDeniedError);
}

async function expectIds(
   file: string,
   source: string,
   ids: number[],
): Promise<void> {
   const result = await run(file, source);
   expect(
      (result.compactResult as unknown as { id: number }[]).map((r) =>
         Number(r.id),
      ),
   ).toEqual(ids);
}

describe("a row filter reached through a selective import is proven against its writer", () => {
   it("importing only the rebinding derivation denies", async () => {
      await expectDenied("min.malloy", "redef_same");
   });

   it("lock variants of it, imported or declared in the importer, deny", async () => {
      for (const s of ["redef_same", "locked_redef", "inh", "m_locked"]) {
         await expectDenied("named.malloy", s);
      }
   });

   it("a nearer own filter replaced by a rebinding back to the farther column denies", async () => {
      for (const s of ["e_src", "e_locked"]) {
         await expectDenied("named.malloy", s);
      }
   });

   it("renaming imports deny", async () => {
      for (const s of ["x", "y", "z", "m_locked"]) {
         await expectDenied("renamed.malloy", s);
      }
   });

   it("aliasing the rebinding derivation, the writer, or both by each other's name denies the derivation", async () => {
      await expectDenied("alias_writer.malloy", "g");
      await expectDenied("alias_writer.malloy", "alias_locked");
      await expectDenied("alias_base.malloy", "redef_same");
      await expectDenied("swapped.malloy", "g");
   });

   it("the shapes that already denied still deny: whole import, base imported alongside, own #(doc), rebinding in another file", async () => {
      for (const s of ["redef_same", "locked_redef", "inh", "e_src"]) {
         await expectDenied("whole.malloy", s);
      }
      await expectDenied("with_base.malloy", "redef_same");
      await expectDenied("doc.malloy", "redef_doc");
      await expectDenied("other.malloy", "redef_other");
   });
});

describe("selective imports without a rebinding answer, bound", () => {
   it("an unannotated derivation imported alone answers the filter's rows", async () => {
      await expectIds("controls.malloy", "plain", [1, 2]);
      await expectIds("controls.malloy", "m_plain_locked", [1, 2]);
   });

   it("a nearer own filter answers on its own column", async () => {
      await expectIds("controls.malloy", "near", [2, 3]);
   });

   it("the gated source imported with a derivation answers the filter's rows", async () => {
      await expectIds("with_base.malloy", "g", [1, 2]);
   });

   it("the gated source imported under another name, even the derivation's, answers the filter's rows", async () => {
      await expectIds("alias_base.malloy", "base", [1, 2]);
      await expectIds("swapped.malloy", "redef_same", [1, 2]);
   });
});

describe("outside a Package, with no compile of the imported file to consult", () => {
   async function standalone(entry: string, source: string) {
      const { model, cleanup } = await createTempModel(FILES, entry, {
         name: "imported-filter-standalone",
      });
      try {
         return await model.runQuery(
            unrecordedAudit(),
            { query: q(source), filterParams: {}, givens: G },
            QueryPrivileges.of({ bypassFilters: true }),
         );
      } finally {
         await cleanup();
      }
   }

   it("importing only the rebinding derivation denies", async () => {
      await expect(
         standalone("min.malloy", "redef_same"),
      ).rejects.toBeInstanceOf(AccessDeniedError);
      await expect(
         standalone("named.malloy", "m_locked"),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("the gated source imported itself answers the filter's rows", async () => {
      const result = await standalone("with_base.malloy", "g");
      expect(
         (result.compactResult as unknown as { id: number }[]).map((r) =>
            Number(r.id),
         ),
      ).toEqual([1, 2]);
   });
});
