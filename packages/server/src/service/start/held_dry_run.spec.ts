// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A dry run of a version that the server already has. */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { resetDeprecatedUsageMetricsForTest } from "../../deprecations/deprecated_usage_metrics";
import { answerToPublish, InputsRefusedError } from "../../errors";
import { logger } from "../../logger";
import type {
   ResourceRepository,
   VersionBindingStore,
} from "../../storage/DatabaseInterface";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { sha256Hex } from "../address/digest";
import { ExtractBinder } from "../extracts/extract_binding";
import { withModel } from "../package/load_package";
import { Package } from "../package/package";
import { packageLoadProblems } from "../server_root/environment_store";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }`,
};
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const KEY = ["pkg", "1.0.0"] as const;

const definesRunSQL = Object.getPrototypeOf(
   DuckDBConnection.prototype,
) as DuckDBConnection;

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

const answer = (pkg: Package) =>
   withModel(pkg, "orders.malloy", (model) =>
      answerTo(model!, "run: kept -> { select: *; order_by: region }"),
   );
const kept = () => stand.server.store.getWholeVersionContract!("env-1", ...KEY);

it("is of the files that it sends, also with the contract that the version has", async () => {
   const { server, held } = stand;
   await server.publish(FILES);
   await server.build();
   const { environment } = server;
   const loaded = (await environment.getVersionService()!.getLoaded(...KEY))!
      .loaded;
   expect(await answer(loaded)).toMatchObject({ servedFrom: "database" });
   const before = { contract: await kept(), held: held.get(NAME) };
   const [row] = await environment.atStart().versions();
   const location = path.join(
      await environment.atStart().folderOf(row!),
      "..",
      "hosts-contract.json",
   );
   fs.writeFileSync(location, before.contract!.file);
   const contract = { location, hash: sha256Hex(before.contract!.file) };

   for (const [measure, n] of [
      ["count()", [1, 2]],
      ["count() + 10", [11, 12]],
   ] as const) {
      const answered = await environment.dryRunInstall(
         "pkg",
         async (staging) => {
            writePackageFiles(
               staging,
               {
                  "orders.malloy": FILES["orders.malloy"].replace(
                     "count()",
                     measure,
                  ),
               },
               { manifest: { name: "pkg", version: "1.0.0" } },
            );
         },
         {
            publish: { contract, accepted: false },
            describe: answer,
         },
      );
      expect(answered).toMatchObject({
         rows: [
            `{"n":${n[0]},"region":"west"}`,
            `{"n":${n[1]},"region":"east"}`,
         ],
         servedFrom: null,
      });
   }
   expect(await kept()).toEqual(before.contract);
   expect(held.get(NAME)).toBe(before.held!);
});

it("says how each stored source would be served, and reads and binds no table for it", async () => {
   const { environment } = stand.server;
   const asked = spyOn(definesRunSQL, "runSQL");
   const said = await environment.dryRunInstall(
      "pkg",
      async (staging) =>
         void writePackageFiles(
            staging,
            {
               "orders.malloy": `${FILES["orders.malloy"]}
#(materialize)
source: listed is orders -> { group_by: region; nest: each is { group_by: customer_id } }
source: over is kept extend { dimension: loud is upper(region) }`,
            },
            { manifest: { name: "pkg", version: "1.0.0" } },
         ),
      {
         describe: async (pkg) => {
            const before = asked.mock.calls.length;
            const verdicts = await pkg.previewServeVerdicts();
            return {
               asked: asked.mock.calls.length - before,
               paths: Object.fromEntries(
                  verdicts.map((v) => [v.sourceName, v.servePath]),
               ),
            };
         },
      },
   );
   asked.mockRestore();
   expect(said).toMatchObject({
      asked: 0,
      paths: { kept: "served_copy", listed: "served_copy" },
   });
});

it("is refused by a check of its publish, and leaves none of its connections open", async () => {
   const { environment } = stand.server;
   const close = spyOn(Package.prototype, "releaseConnections");
   const refused = await environment
      .dryRunInstall(
         "pkg",
         async (staging) =>
            void writePackageFiles(staging, FILES, {
               manifest: { name: "pkg", version: "1.0.0" },
            }),
         {
            validate: () => "It is refused.",
            describe: () => "described",
         },
      )
      .then(String, String);
   expect(refused).toContain("It is refused.");
   const closes = close.mock.calls.length;
   close.mockRestore();
   expect(closes).toBeGreaterThan(0);
   expect(stand.held.all()).toEqual([]);
});

it("counts and logs nothing as served, and keeps no place of an extract", async () => {
   const { environment } = stand.server;
   const metrics = await startMetricsHarness();
   resetDeprecatedUsageMetricsForTest();
   const warn = spyOn(logger, "warn");
   const keeps = spyOn(ExtractBinder.prototype, "keepPlacesFor");
   const files = {
      ...FILES,
      "skills/old/SKILL.md": "---\nname: old\ndescription: d\n---\n\nbody\n",
   };
   const manifest = {
      name: "pkg",
      version: "1.0.0",
      workflows: { refused: { surprise: 1 } },
   };
   const seen = async () => ({
      logged: warn.mock.calls.filter(
         ([message]) => String(message) === "Workflow is not served",
      ).length,
      counted: await metrics.collectCounter(
         "publisher_deprecated_usage_total",
         { feature: "skills_dir" },
      ),
      kept: keeps.mock.calls.length,
   });
   try {
      const codes = await environment.dryRunInstall(
         "pkg",
         async (staging) =>
            void writePackageFiles(staging, files, { manifest }),
         {
            describe: (pkg) =>
               (pkg.getPackageMetadata().warnings ?? []).map(
                  ({ code }) => code,
               ),
         },
      );
      expect(codes).toContain("workflow-not-served");
      expect(await seen()).toEqual({ logged: 0, counted: 0, kept: 0 });
      // Published, it is all of these.
      await environment
         .getVersionService()!
         .publish(
            "pkg",
            async (staging) =>
               void writePackageFiles(staging, files, { manifest }),
            { sourceLocation: "test", promotion: "on-publish" },
         );
      const { logged, counted, kept } = await seen();
      expect(Math.min(logged, counted, kept)).toBeGreaterThan(0);
   } finally {
      keeps.mockRestore();
      warn.mockRestore();
      await metrics.shutdown();
   }
});

it("does not count a stored entry with no generation, which each bind of the version does", async () => {
   const { server } = stand;
   await server.publish(FILES);
   await server.build();
   const repo = server.store as ResourceRepository;
   const [run] = await repo.listMaterializations("env-1", "pkg");
   const [[address, built]] = Object.entries(run!.manifest!.entries!) as [
      [string, object],
   ];
   const { generation: _, ...old } = built as { generation?: number };
   const at = fs.mkdtempSync(path.join(os.tmpdir(), "no-generation-"));
   const manifest = path.join(at, "manifest.json");
   const metrics = await startMetricsHarness();
   resetDeprecatedUsageMetricsForTest();
   const counted = () =>
      metrics.collectCounter("publisher_deprecated_usage_total", {
         feature: "stored_entry_without_generation",
      });
   try {
      const versions = server.environment.getVersionService()!;
      for (const binds of [1, 2]) {
         // Of the same entries it would be no bind.
         const entry = { ...old, dataAsOf: `2026-12-0${binds}T00:00:00Z` };
         fs.writeFileSync(
            manifest,
            JSON.stringify({ entries: { [address]: entry } }),
         );
         await versions.setManifest(...KEY, manifest);
         expect(await counted()).toBe(binds);
      }
      await server.environment.dryRunInstall(
         "pkg",
         async (staging) =>
            void writePackageFiles(staging, FILES, {
               manifest: {
                  name: "pkg",
                  version: "1.0.0",
                  manifestLocation: manifest,
               },
            }),
         { describe: () => undefined },
      );
      expect(await counted()).toBe(2);
      // What a bind refused is not bound, and one that names a generation is not old.
      await expect(
         versions.setManifest(...KEY, `${manifest}.none`),
      ).rejects.toThrow();
      fs.writeFileSync(
         manifest,
         JSON.stringify({ entries: { [address]: built } }),
      );
      await versions.setManifest(...KEY, manifest);
      expect(await counted()).toBe(2);
   } finally {
      await metrics.shutdown();
      fs.rmSync(at, { recursive: true, force: true });
   }
});

/** What the environment holds of the versions that it bound. */
interface Kept {
   lastBoundManifests: Map<string, unknown>;
   stateSlot(...of: typeof KEY): {
      extractPlaces: { content: unknown; tables: unknown };
   };
}

it("leaves the version as it was: its row, its manifest and what is in memory", async () => {
   const { server, held } = stand;
   await server.publish(FILES);
   await server.build();
   const { environment } = server;
   const repo = server.store as ResourceRepository;
   const [run] = await repo.listMaterializations("env-1", "pkg");
   const at = fs.mkdtempSync(path.join(os.tmpdir(), "bound-before-"));
   const manifest = path.join(at, "manifest.json");
   fs.writeFileSync(
      manifest,
      JSON.stringify({ entries: run!.manifest!.entries }),
   );
   const seen = async () => {
      const kept = environment as unknown as Kept;
      const { content, tables } = kept.stateSlot(...KEY).extractPlaces;
      return structuredClone({
         row: await (repo as VersionBindingStore).getVersionBinding(
            "env-1",
            ...KEY,
         ),
         manifests: [...kept.lastBoundManifests],
         memory: { content, tables },
      });
   };
   try {
      const versions = environment.getVersionService()!;
      await versions.setManifest(...KEY, manifest);
      const before = { ...(await seen()), held: held.get(NAME) };
      expect(before.row?.manifestPath).toBe(manifest);
      expect(JSON.parse(before.row!.binding).models.keys).not.toEqual([]);
      expect(before.manifests).toHaveLength(1);
      expect(before.memory.tables).toBeDefined();
      for (const added of ["", "\nsource: more is orders"]) {
         await environment.dryRunInstall(
            "pkg",
            async (staging) =>
               void writePackageFiles(
                  staging,
                  { "orders.malloy": FILES["orders.malloy"] + added },
                  { manifest: { name: "pkg", version: "1.0.0" } },
               ),
            { describe: () => undefined },
         );
         const { held: heldBefore, ...rest } = before;
         expect(await seen()).toEqual(rest);
         expect(held.get(NAME)).toBe(heldBefore!);
      }
      const { loaded } = (await versions.getLoaded(...KEY))!;
      expect(await answer(loaded)).toMatchObject({ servedFrom: "database" });
   } finally {
      fs.rmSync(at, { recursive: true, force: true });
   }
});

it("names the file that reads a missing table in the answer to a publish, and leaves the earlier version", async () => {
   const { server } = stand;
   await server.publish(FILES);
   const { environment } = server;
   const files = {
      ...FILES,
      "other.malloy": "source: broken is warehouse.table('no_such_table')\n",
   };
   const staged = async (staging: string) =>
      void writePackageFiles(staging, files, {
         manifest: { name: "pkg", version: "1.0.1" },
      });
   const said =
      'Table "no_such_table" on connection warehouse, which other.malloy reads, is gone or could not be read. (load-table-missing)';
   const versions = environment.getVersionService()!;
   const options = {
      sourceLocation: "/spec/pkg",
      promotion: "on-publish",
   } as const;
   for (const refuse of [
      () =>
         environment.dryRunInstall("pkg", staged, {
            publish: { accepted: false },
            describe: () => undefined,
         }),
      () => versions.publish("pkg", staged, options),
   ]) {
      const error = await refuse().then(() => undefined, answerToPublish);
      expect(error).toBeInstanceOf(InputsRefusedError);
      expect((error as Error).message).toContain(said);
   }
   const found = async () =>
      (await versions.listVersions("pkg")).versions.map(
         ({ versionId }) => versionId,
      );
   expect(await found()).toEqual(["1.0.0"]);
   const { loaded } = (await versions.getLoaded(...KEY))!;
   expect(
      await withModel(loaded, "orders.malloy", (model) =>
         answerTo(model!, "run: kept -> { select: * }"),
      ),
   ).toHaveProperty("rows");

   // Accepted, its missing table is told as before.
   await versions.publish("pkg", staged, { ...options, accepted: true });
   expect(await found()).toContain("1.0.1");
   const { loaded: next } = (await versions.getLoaded("pkg", "1.0.1"))!;
   const missing = environment.heldVersion("pkg", "1.0.1")?.missing;
   expect(missing).toMatchObject([{ asked: "no_such_table" }]);
   for (const told of [
      missing,
      packageLoadProblems("e1", environment),
      next.getPackageMetadata(),
   ]) {
      expect(JSON.stringify(told)).not.toContain("which other.malloy reads");
   }
}, 60_000);
