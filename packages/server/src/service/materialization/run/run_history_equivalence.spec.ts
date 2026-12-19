// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What each caller that folds a package's run history computes must be what it
// computed from the full list, across commits, archives, deletes and rebinds,
// for `scope: package` and `scope: version` and for orchestrated runs. The
// reference is the same store read with no cached history (a repository that
// offers no listRunHistory, which readRunHistory reads in full).
import { afterEach, describe, expect, it } from "bun:test";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../../storage/duckdb/schema";
import {
   type ServingReader,
   SUPERSEDED_TABLES_KEY,
   WRITES_TABLES_KEY,
} from "../domain/serving_line";
import { runStoreBindingResolverFor } from "./run_history";
import { readRunHistory } from "./run_history";
import { TableClaims } from "./table_claims";

const ENV = "env-1";
const dbs: DuckDBConnection[] = [];

afterEach(async () => {
   while (dbs.length) await dbs.pop()!.close();
});

const manifest = (...tables: string[]) =>
   ({
      strict: false,
      builtAt: "2026-11-15T00:00:00Z",
      entries: Object.fromEntries(
         tables.map((t) => [
            `eid-${t}`,
            { sourceEntityId: `eid-${t}`, physicalTableName: t },
         ]),
      ),
   }) as never;

const READERS: ServingReader[] = [
   {},
   { versionId: "1.0.0" },
   { versionId: "2.0.0" },
   { versionId: "2.0.0", owned: "2.0.0" },
   { versionId: "3.0.0", owned: "3.0.0" },
];

/** What every caller computes, as plain data, from one repository. */
async function answers(repo: ResourceRepository, packageName = "pkg") {
   const out: Record<string, unknown> = {};
   for (const [i, reader] of READERS.entries()) {
      out[`binding ${i}`] = await runStoreBindingResolverFor(repo, ENV)(
         packageName,
         reader,
      );
   }
   const claims = new TableClaims(() => repo as never);
   for (const table of ["t_a", "t_b", "t_c", "t_free"]) {
      for (const instructed of [false, true]) {
         out[`claim ${table} ${instructed}`] = await claims
            .assertTablesFree(ENV, packageName, [table], undefined, instructed)
            .then(
               () => "free",
               (e: Error) => e.message,
            );
      }
   }
   out.history = await readRunHistory(repo, ENV, packageName);
   out.versionHistory = await readRunHistory(repo, ENV, packageName, {
      version: "2.0.0",
      includeUnversioned: true,
   });
   return JSON.parse(JSON.stringify(out));
}

describe("callers that fold run history", () => {
   it("compute what they computed from the full list, step by step", async () => {
      const db = new DuckDBConnection(":memory:");
      dbs.push(db);
      await db.initialize();
      await initializeSchema(db);
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, 'env', '/env', now(), now())`,
         [ENV],
      );
      const repo = createDuckDBRepository(db);
      const reference: ResourceRepository = {
         ...repo,
         listRunHistory: undefined,
      };
      let steps = 0;
      const same = async (what: string) => {
         // Ask the cached store twice: the second answer is the kept one.
         const cached = await answers(repo);
         const kept = await answers(repo);
         const full = await answers(reference);
         expect({ what, answers: cached }).toEqual({ what, answers: full });
         expect({ what, answers: kept }).toEqual({ what, answers: full });
         steps++;
      };
      await same("empty");

      // A `scope: package` auto-run, building then committing.
      const a = await repo.createMaterialization(
         ENV,
         "pkg",
         "PENDING",
         { mode: "auto", scope: "package", [WRITES_TABLES_KEY]: ["t_a"] },
         { version: "1.0.0" },
      );
      await same("auto run pending");
      await repo.updateMaterialization(a.id, {
         status: "MANIFEST_FILE_READY",
         manifest: manifest("t_a"),
         completedAt: new Date(Date.now() - 3000),
      });
      await same("auto run committed");

      // An orchestrated (host-instructed) run of another version.
      const b = await repo.createMaterialization(
         ENV,
         "pkg",
         "PENDING",
         { mode: "orchestrated", [WRITES_TABLES_KEY]: ["t_b"] },
         { version: "2.0.0" },
      );
      await same("orchestrated run pending");
      await repo.updateMaterializationFrom(
         b.id,
         {
            status: "MANIFEST_FILE_READY",
            manifest: manifest("t_b"),
            completedAt: new Date(Date.now() - 2000),
         },
         ["PENDING"],
      );
      await same("orchestrated run committed");

      // A `scope: version` run, which holds its own version's slot.
      const c = await repo.createMaterialization(
         ENV,
         "pkg",
         "PENDING",
         { mode: "auto", scope: "version", [WRITES_TABLES_KEY]: ["t_c"] },
         { version: "3.0.0", lockVersion: "3.0.0" },
      );
      await same("version-scoped run pending");
      await repo.updateMaterialization(c.id, {
         status: "MANIFEST_FILE_READY",
         manifest: manifest("t_c"),
         completedAt: new Date(Date.now() - 1000),
      });
      await same("version-scoped run committed");

      // A reclaim mark: the newest run supersedes a table of its own.
      await repo.updateMaterialization(a.id, {
         metadata: {
            mode: "auto",
            scope: "package",
            [SUPERSEDED_TABLES_KEY]: ["t_a"],
         },
      });
      await same("a table marked superseded");

      // A failed run, and a status change that does not apply.
      const d = await repo.createMaterialization(
         ENV,
         "pkg",
         "PENDING",
         { mode: "auto", scope: "package", [WRITES_TABLES_KEY]: ["t_free"] },
         { version: "1.0.0" },
      );
      await same("second auto run active");
      await repo.updateMaterializationFrom(d.id, { status: "FAILED" }, [
         "PENDING",
      ]);
      await repo.updateMaterializationFrom(d.id, { status: "CANCELLED" }, [
         "PENDING",
      ]);
      await same("second auto run failed");

      // Deletes.
      await repo.deleteMaterialization(b.id);
      await same("orchestrated run deleted");
      await repo.deleteMaterialization(c.id);
      await same("version-scoped run deleted");

      // A rebind of a loaded package is the same fold again; ask many times.
      for (let i = 0; i < 5; i++) await same(`rebind ${i}`);

      const pkg = await repo.createPackage({
         environmentId: ENV,
         name: "pkg",
         manifestPath: "/env/pkg",
      });
      await repo.deletePackage(pkg.id);
      await same("package deleted");
      expect(steps).toBeGreaterThan(14);
   });
});
