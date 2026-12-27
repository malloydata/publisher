// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An inherited `#(access_filter)` on the entry point's extend chain is proven
 * to read the column it was written against whatever else the entry point
 * declares: a lock of its own, an inherited lock declared nearer than the
 * filter, or none. The proof finds where the filter was written by its
 * `#(access_filter)` note only. Taking a nearer `#(authorize)` note as the
 * filter's author compared a source that had defined the filtered name again
 * with itself, and answered with the rows of the wrong column.
 *
 * The fixture (`tests/fixtures/own-lock-inherited-filter/files.ts`) gives `org_id` and
 * `owner` different values on every row, so a misbound filter returns a
 * DIFFERENT row set (ids 2 and 3 for GROUPS [1]) rather than an empty one;
 * bound correctly it returns ids 1 and 2. Every case below either denies or
 * answers bound; none may answer ids 2 and 3 through the inherited filter.
 *
 * Loaded through `Package.create` (the worker-pool load and the sibling
 * resolver), the path a served package takes.
 */
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { AccessDeniedError } from "../../../src/errors";
import { logger } from "../../../src/logger";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import type { Model } from "../../../src/service/package/model";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../../../src/test_helpers/temp_package";
import {
   FILES,
   MANIFEST,
   PACKAGE_NAME,
} from "../../fixtures/own-lock-inherited-filter/files";
import { heldModel } from "../../../src/test_helpers/spec_environment";

const ANALYST: Record<string, GivenValue> = {
   GROUPS: [1],
   ROLE: "analyst",
   VALS: ["a", "b", "c"],
};

const rows = (source: string) =>
   `run: ${source} -> { group_by: id, org_id, val; order_by: id }`;

let loaded: LoadedTempPackage;
let model: Model;

beforeAll(async () => {
   loaded = await loadTempPackage(FILES, {
      name: PACKAGE_NAME,
      manifest: MANIFEST,
   });
   const m = await heldModel(loaded.pkg, "model.malloy");
   if (!m) throw new Error("fixture model did not load");
   model = m;
});

afterAll(async () => {
   await loaded?.cleanup();
});

function run(
   request: { query?: string; queryName?: string },
   givens: Record<string, GivenValue> = ANALYST,
) {
   return model.runQuery(
      unrecordedAudit(),
      { ...request, filterParams: {}, givens },
      QueryPrivileges.of({ bypassFilters: true }),
   );
}

function idsOf(result: { compactResult: unknown }): number[] {
   return (result.compactResult as unknown as { id: number }[]).map(
      (r) => r.id,
   );
}

/**
 * Denied with a 403, and denied because the inherited filter's field resolves
 * to a different column, not for an unrelated reason. The reason's log line
 * may be the attach failure's `warn` or the inherited-filter `info`, so both
 * are read.
 */
async function expectMisbindDenied(
   request: { query?: string; queryName?: string },
   givens: Record<string, GivenValue> = ANALYST,
): Promise<void> {
   const debug = spyOn(logger, "debug");
   const info = spyOn(logger, "info");
   const warn = spyOn(logger, "warn");
   try {
      await expect(run(request, givens)).rejects.toBeInstanceOf(
         AccessDeniedError,
      );
      const logged = [
         ...debug.mock.calls,
         ...info.mock.calls,
         ...warn.mock.calls,
      ]
         .map((c) => JSON.stringify(c))
         .join("\n");
      expect(logged).toContain("resolves to a different field");
   } finally {
      debug.mockRestore();
      info.mockRestore();
      warn.mockRestore();
   }
}

async function expectIds(
   request: { query?: string; queryName?: string },
   expected: number[],
   givens: Record<string, GivenValue> = ANALYST,
): Promise<void> {
   expect(idsOf(await run(request, givens))).toEqual(expected);
}

describe("an inherited row filter is proven bound whatever lock the entry point carries", () => {
   it("no lock: the rebinding derivation denies (the control)", async () => {
      await expectMisbindDenied({ query: rows("gate_redef") }, { GROUPS: [1] });
   });

   it("own lock reading a given: denies, never the other column's rows", async () => {
      await expectMisbindDenied({ query: rows("locked_gate_redef") });
   });

   it("own lock reading no given (`true`): denies", async () => {
      await expectMisbindDenied({ query: rows("open_lock_gate_redef") });
   });

   it("an own lock that refuses the caller still refuses", async () => {
      await expect(
         run(
            { query: rows("locked_gate_redef") },
            { ...ANALYST, ROLE: "viewer" },
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("own lock directly on the rebinding source's extension: denies", async () => {
      await expectMisbindDenied({ query: rows("mid_lock") });
   });

   it("inherited lock declared nearer than the filter: denies", async () => {
      await expectMisbindDenied({ query: rows("inherits_both") });
   });

   it("inherited lock declared above the rebinding: denies", async () => {
      await expectMisbindDenied({ query: rows("lock_above_redef") });
   });

   it("a chain of several extends, the lock between the rebinding and the entry point: denies at every link", async () => {
      for (const source of ["chain_2", "chain_3", "chain_4"]) {
         await expectMisbindDenied({ query: rows(source) });
      }
   });

   it("a plain model-file rename of the locked entry point: denies", async () => {
      await expectMisbindDenied({ query: rows("alias_locked") });
   });

   it("the filter declared in an imported file: denies", async () => {
      await expectMisbindDenied({ query: rows("locked_imported_redef") });
   });

   it("a query-source derivation of the locked entry point: denies", async () => {
      await expectMisbindDenied({ query: rows("derived_locked") });
   });

   it("a composite with its own lock over the rebinding member: denies", async () => {
      await expect(run({ query: rows("comp_locked") })).rejects.toBeInstanceOf(
         AccessDeniedError,
      );
   });

   it("a named view on the locked entry point: denies", async () => {
      await expectMisbindDenied({ query: "run: locked_with_view -> by_id" });
   });

   it("a named query over the locked entry point: denies, by text and by name", async () => {
      await expectMisbindDenied({ query: "run: q_locked" });
      await expectMisbindDenied({ queryName: "q_locked" });
   });

   it("inline extends in the query text: denies", async () => {
      await expectMisbindDenied({
         query:
            "run: locked_plain extend { except: org_id } extend { rename: org_id is owner } -> " +
            "{ group_by: id, org_id, val }",
      });
      await expectMisbindDenied({
         query:
            "run: (locked_gate_redef extend { measure: q is count() }) -> " +
            "{ group_by: id, org_id, val }",
      });
   });

   it("a multi-stage query over the locked entry point: denies", async () => {
      await expectMisbindDenied({
         query: "run: locked_gate_redef -> { group_by: id, org_id, val } -> { select: id, org_id }",
      });
   });
});

describe("the same shapes without the rebinding answer, bound", () => {
   it("own lock over the gated source: the inherited filter's rows", async () => {
      await expectIds({ query: rows("locked_plain") }, [1, 2]);
   });

   it("own lock, renaming a field the filter does not read: the inherited filter's rows", async () => {
      await expectIds(
         {
            query: "run: locked_renamed_other -> { group_by: id, org_id, label; order_by: id }",
         },
         [1, 2],
      );
   });

   it("own lock and own row filter: the own filter replaces the inherited one, read in its own field space", async () => {
      // The entry point's own `org_id` IS the `owner` column; its author wrote
      // the filter against it (docs/authorize.md: an own gate replaces the
      // inherited one on its route).
      await expectIds({ query: rows("own_both") }, [2, 3]);
   });

   it("own row filter over the rebinding: replaces the inherited one", async () => {
      await expectIds({ query: rows("own_filter_redef") }, [1, 2, 3]);
   });

   it("own row filter under an inherited lock: replaces the filter, keeps the lock", async () => {
      await expectIds({ query: rows("own_filter_inh_lock") }, [1, 2, 3]);
      await expect(
         run(
            { query: rows("own_filter_inh_lock") },
            { ...ANALYST, ROLE: "viewer" },
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });
});
