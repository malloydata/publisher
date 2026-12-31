// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The entity index and the catalog read a package's files against each other,
 * so every model comes from one load, also when a reload lands meanwhile.
 */

import { beforeAll, describe, expect, it } from "bun:test";
import {
   compileModelFiles,
   storeServing,
} from "../../test_helpers/get_context_join_fixture";
import { withCatalogInput } from "./catalog";
import { getPackageIndex } from "./package_entities";

type Files = {
   listModels: () => Promise<{ path: string }[]>;
   getModel: (path: string) => unknown;
};

const filesOf = (field: string) => ({
   "a.malloy": `source: a is duckdb.sql("SELECT 1 AS ${field}_a")`,
   "b.malloy": `source: b is duckdb.sql("SELECT 1 AS ${field}_b")`,
});

let before: Files;
let after: Files;

beforeAll(async () => {
   before = (await compileModelFiles(filesOf("old"))).pkg as Files;
   after = (await compileModelFiles(filesOf("new"))).pkg as Files;
});

/** A package that a reload changes in place, as soon as a reader waits after its first read. */
function reloadedMeanwhile() {
   let serving = before;
   const reads: string[] = [];
   return {
      reads,
      pkg: {
         listModels: () => before.listModels(),
         getModel: (path: string) => {
            reads.push(path);
            queueMicrotask(() => {
               serving = after;
            });
            return serving.getModel(path);
         },
      },
   };
}

const indexOf = (pkg: unknown) =>
   getPackageIndex(new WeakMap(), storeServing(pkg), "env", "pkg");

describe("a reload while a package's models are read", () => {
   it("leaves the entity index of one load, each model read once", async () => {
      const { pkg, reads } = reloadedMeanwhile();
      const { directEntities } = await indexOf(pkg);
      const names = directEntities.map((entity) => entity.name);
      expect(names).toContain("old_a");
      expect(names).toContain("old_b");
      expect(names.filter((name) => name.startsWith("new_"))).toEqual([]);
      expect(reads).toEqual(["a.malloy", "b.malloy"]);
   });

   it("leaves the catalog's models of one load, each read once", async () => {
      const pkgIndex = await indexOf(before);
      const { pkg, reads } = reloadedMeanwhile();
      const read = await withCatalogInput(
         { ...pkgIndex, pkg: pkg as unknown as typeof pkgIndex.pkg },
         ({ models }) => JSON.stringify(models),
      );
      expect(read).toContain("old_a");
      expect(read).toContain("old_b");
      expect(read).not.toContain("new_");
      expect(reads).toEqual(["a.malloy", "b.malloy"]);
   });
});
