// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A run's control fields as the API answers them: from their columns, in the
// places 0.32.x answers them from the run's metadata (#2852).

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { runAnswerOf0320 } from "../../test_helpers/run_answer_0320";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type { CatalogDriver } from "../catalog_driver";
import type { ResourceRepository } from "../DatabaseInterface";
import { createDuckDBRepository } from "../duckdb/DuckDBRepository";
import { toApiRun } from "./run";

/** A run's metadata as MaterializationService records it, and its version. */
const RUNS: Record<
   string,
   { metadata: Record<string, unknown> | null; version: string | null }
> = {
   "an auto-run of a package with no version": {
      metadata: { sourceNames: null, mode: "auto", trigger: "on_demand" },
      version: null,
   },
   "a scheduled run of a version": {
      metadata: {
         mode: "auto",
         trigger: "scheduler",
         versionId: "1.0.0",
         scope: "package",
      },
      version: "1.0.0",
   },
   "a host's run of a version": {
      metadata: {
         mode: "orchestrated",
         trigger: "on_demand",
         fence: 7,
         versionId: "2.0.0",
         scope: "version",
         writesTables: ["t"],
      },
      version: "2.0.0",
   },
   "a run that recorded no metadata": { metadata: null, version: null },
};

let close: () => Promise<void>;
let db: CatalogDriver;
let repo: ResourceRepository;
let envId: string;

beforeEach(async () => {
   // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
   ({ db, close } = await openSpecCatalog());
   repo = createDuckDBRepository(db);
   envId = (await repo.createEnvironment({ name: "env", path: "/tmp/env" })).id;
});

afterEach(async () => {
   await close();
});

const answer = async (id: string) =>
   toApiRun((await repo.getMaterializationById(id))!);

for (const [name, { metadata, version }] of Object.entries(RUNS)) {
   describe(name, () => {
      const create = async () =>
         (
            await repo.createMaterialization(envId, "p", "PENDING", metadata, {
               version,
            })
         ).id;

      it("is answered as 0.32.0 answers it, at each step", async () => {
         const id = await create();
         const same = async () => {
            const now = await answer(id);
            expect(now).toEqual((await runAnswerOf0320(db, id)) as typeof now);
            return now.metadata;
         };
         expect(await same()).toEqual(metadata);
         await repo.updateMaterialization(id, {
            startedAt: new Date(),
            metadata: { ...metadata, sourcesBuilt: 1 },
         });
         expect(await same()).toEqual({ ...metadata, sourcesBuilt: 1 });
         await repo.updateMaterializationFrom(
            id,
            { status: "FAILED", error: "x", completedAt: new Date() },
            ["PENDING"],
         );
         expect(await same()).toEqual({ ...metadata, sourcesBuilt: 1 });
      });

      it("is answered the same when its metadata holds no copy", async () => {
         const id = await create();
         const before = await answer(id);
         const {
            mode: _mode,
            trigger: _trigger,
            scope: _scope,
            versionId: _versionId,
            ...rest
         } = metadata ?? {};
         await db.run("UPDATE materializations SET metadata = ? WHERE id = ?", [
            Object.keys(rest).length > 0 ? JSON.stringify(rest) : null,
            id,
         ]);
         expect(await answer(id)).toEqual(before);
      });
   });
}

describe("a run whose columns and metadata disagree", () => {
   it("is answered from the columns", async () => {
      const { id } = await repo.createMaterialization(
         envId,
         "p",
         "FAILED",
         { mode: "auto", trigger: "scheduler", versionId: "1.0.0", scope: "x" },
         { version: "1.0.0" },
      );
      await db.run(
         `UPDATE materializations SET mode = 'm', trigger = 't', scope = 's', version = 'v'
           WHERE id = ?`,
         [id],
      );
      expect((await answer(id)).metadata).toEqual({
         mode: "m",
         trigger: "t",
         versionId: "v",
         scope: "s",
      });
   });

   it("keeps the metadata's value where the column holds nothing", async () => {
      const metadata = { mode: "auto", trigger: "on_demand" };
      const { id } = await repo.createMaterialization(
         envId,
         "p",
         "FAILED",
         metadata,
      );
      await db.run(
         "UPDATE materializations SET mode = NULL, trigger = NULL WHERE id = ?",
         [id],
      );
      expect((await answer(id)).metadata).toEqual(metadata);
   });
});

it("keeps to itself which file declares each table", async () => {
   const metadata = { mode: "auto", tableOwners: { a: { file: "m.malloy" } } };
   const { id } = await repo.createMaterialization(
      envId,
      "p",
      "PENDING",
      metadata,
      { version: null },
   );
   expect((await answer(id)).metadata).toEqual({ mode: "auto" });
   expect((await repo.getMaterializationById(id))!.metadata).toMatchObject(
      metadata,
   );
});
