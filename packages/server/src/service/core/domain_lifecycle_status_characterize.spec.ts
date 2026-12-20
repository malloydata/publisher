// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P0 characterization SD-G1 (docs/design/server-domain.md §5.2): what `/status` and the
 * version listing answer after each lifecycle transition of today's
 * aggregates (create, load, reload, stale reload, failed install, unload,
 * delete; publish, promote, set latest, archive, unarchive, a read that
 * loads, a manifest put and clear, a re-check beside the served copy, an
 * eviction, a version delete, a package delete and its republish, an
 * environment delete and recreate, a restart), DuckDB only, pinned by one
 * golden. SD-P1 and SD-P3 move these states onto PackageNode and VersionSlot objects; the
 * golden must not move.
 *
 * Each step's entry is `/status` (includeLoading) without what differs
 * between runs (clocks, durations, ids, paths, memory) and the listing of
 * each versioned package's versions.
 *
 * A long-term golden, so it runs in the nightly suite, not on every pull
 * request (test_helpers/nightly.ts). Run or regenerate it by hand:
 *    PUBLISHER_TEST_NIGHTLY=true bun test src/service/core/domain_lifecycle_status_characterize.spec.ts
 *    PUBLISHER_TEST_NIGHTLY=true UPDATE_GOLDEN=1 bun test src/service/core/domain_lifecycle_status_characterize.spec.ts
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import {
   BROKEN_MODEL,
   bootDomainServer,
   type DomainServer,
   GOOD_MODEL,
} from "../../test_helpers/domain_harness";
import { NIGHTLY } from "../../test_helpers/nightly";
import { parsePackageName } from "./identity";

const GOLDEN = path.join(
   import.meta.dir,
   "../../testdata/domain_lifecycle_status.golden.json",
);

/** Fields whose value differs from run to run, dropped wherever they occur. */
const VOLATILE = new Set([
   "timestamp",
   "version",
   "loadingSince",
   "lastLoadedAt",
   "loadedAt",
   "createdAt",
   "updatedAt",
   "publishedAt",
   "archivedAt",
   "builtAt",
   "durationMs",
   "duckdbMemoryOvercommit",
   "memory",
   "uptimeSeconds",
   "bootId",
   "contentHash",
   "id",
   "environmentId",
   "location",
   "sourceLocation",
]);

let server: DomainServer;
const golden: Record<string, unknown> = {};

function normalize(value: unknown, root: string): unknown {
   if (Array.isArray(value)) return value.map((v) => normalize(v, root));
   if (value && typeof value === "object") {
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(value).sort()) {
         if (VOLATILE.has(key)) continue;
         out[key] = normalize((value as Record<string, unknown>)[key], root);
      }
      return out;
   }
   if (typeof value === "string") {
      return (
         value
            .split(root)
            .join("<root>")
            // A path under the root keeps the OS's separators (a bound
            // manifest's location on Windows): pin it with "/" on every OS.
            .replace(/<root>[^\s"]*/g, (p) => p.replaceAll("\\", "/"))
            .replace(
               /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g,
               "<uuid>",
            )
            .replace(/\d{4}-\d\d-\d\dT[\d:.]+Z/g, "<time>")
            .replace(/\d+(\.\d+)?\s?(ms|s)\b/g, "<duration>")
      );
   }
   return value;
}

async function snapshot(): Promise<unknown> {
   const status = (await server.store.getStatus({
      includeLoading: true,
   })) as {
      environments: Array<{ name?: string }>;
      connections?: unknown;
   };
   // The session broker is process-wide: its connections are
   // whatever earlier specs in the same bun process left brokered, never
   // this DuckDB-only server's.
   delete status.connections;
   status.environments.sort((a, b) =>
      (a.name ?? "").localeCompare(b.name ?? ""),
   );
   const versions: Record<string, unknown> = {};
   for (const environment of server.store.getLoadedEnvironments()) {
      const service = environment.getVersionService();
      if (!service) continue;
      const rows = await service.listAllVersions();
      for (const row of rows) {
         const key = `${environment.getEnvironmentName()}/${row.packageName}`;
         const list = (versions[key] ??= []) as unknown[];
         list.push({
            versionId: row.versionId,
            latest: row.latest,
            archived: Boolean(row.archivedAt),
            manifest: row.manifestPath ? "bound" : null,
         });
      }
   }
   return normalize({ status, versions }, server.root);
}

async function step(name: string, fn: () => Promise<unknown>): Promise<void> {
   let outcome: string = "ok";
   try {
      await fn();
   } catch (error) {
      outcome = `refused: ${(error as Error).constructor.name}`;
   }
   await server.settle();
   golden[name] = { outcome, ...((await snapshot()) as object) };
}

function manifestFile(): string {
   const file = path.join(server.root, "manifest.json");
   fs.writeFileSync(
      file,
      JSON.stringify({ builtAt: "2026-01-01T00:00:00.000Z", entries: {} }),
   );
   return file;
}

beforeAll(async () => {
   if (!NIGHTLY) return;
   server = await bootDomainServer(
      [
         { name: "dev", packages: ["a", "b"] },
         { name: "org", packages: ["anchor"] },
      ],
      { PUBLISHER_WATCH: "dev" },
   );
   const s = server;
   await step("01 boot", async () => {});

   const dev = await s.environment("dev");
   const modelOf = (pkg: string) =>
      path.join(dev.packageRoot(pkg), "model.malloy");
   await step(
      "02 unversioned reload that fails to compile (stale)",
      async () => {
         fs.writeFileSync(modelOf("a"), BROKEN_MODEL);
         await s.packages.reloadPackage("dev", "a");
      },
   );
   await step("03 unversioned reload, fixed", async () => {
      fs.writeFileSync(modelOf("a"), GOOD_MODEL);
      await s.packages.reloadPackage("dev", "a");
   });
   await step("04 unversioned add", async () => {
      fs.cpSync(s.source("w"), path.join(dev.getEnvironmentPath(), "w"), {
         recursive: true,
      });
      await s.packages.addPackage("dev", { name: "w" });
   });
   await step("05 unversioned add that fails to load", async () => {
      fs.cpSync(
         s.source("e", undefined, BROKEN_MODEL),
         path.join(dev.getEnvironmentPath(), "e"),
         { recursive: true },
      );
      await s.packages.addPackage("dev", { name: "e" });
   });
   await step("06 unversioned unload", () => dev.unloadPackage("b"));
   await step("07 unversioned read loads it again", () =>
      dev.getPackage(parsePackageName("b"), false),
   );
   await step("08 unversioned delete", () =>
      s.packages.deletePackage("dev", "w"),
   );

   const publish = (v: string) =>
      s.packages.addPackage("org", {
         name: "sales",
         location: s.source("sales", v),
      });
   await step("09 first publish", () => publish("1.0.0"));
   await step("10 second publish (promoted on publish)", () =>
      publish("1.1.0"),
   );
   await step("11 republish of an existing version, same content", () =>
      publish("1.1.0"),
   );
   await step("12 set latest back", () =>
      s.versions.setLatest("org", "sales", { version: "1.0.0" }),
   );
   await step("13 archive", () =>
      s.versions.updateVersion("org", "sales", "1.1.0", { archived: true }),
   );
   await step("14 archive latest is refused", () =>
      s.versions.updateVersion("org", "sales", "1.0.0", { archived: true }),
   );
   await step("15 unarchive", () =>
      s.versions.updateVersion("org", "sales", "1.1.0", { archived: false }),
   );
   const versions = await s.versionService("org");
   await step("16 a read loads the unarchived version", () =>
      versions.getLoaded("sales", "1.1.0"),
   );
   const manifest = manifestFile();
   await step("17 manifest put", () =>
      s.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: manifest,
      }),
   );
   await step("18 manifest clear", () =>
      s.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: null,
      }),
   );
   const org = await s.environment("org");
   await step("19 re-check beside the served copy", () =>
      org.recheckVersion("sales", "1.0.0", "route"),
   );
   await step("20 eviction for memory", async () =>
      org.unloadVersionForMemory("sales", "1.1.0"),
   );
   await step("21 delete the latest version is refused", () =>
      s.versions.deleteVersion("org", "sales", "1.0.0"),
   );
   await step("22 version delete", () =>
      s.versions.deleteVersion("org", "sales", "1.1.0"),
   );
   await step("23 versioned package delete", () =>
      s.packages.deletePackage("org", "sales"),
   );
   await step("24 republish after the package's delete", () =>
      publish("1.1.0"),
   );
   await step("25 environment create", () =>
      s.store.addEnvironment({ name: "temp", connections: [] } as never),
   );
   await step("26 environment delete", () => s.store.deleteEnvironment("temp"));
   await step("27 environment recreate", () =>
      s.store.addEnvironment({ name: "temp", connections: [] } as never),
   );
   await step("28 restart", () => s.restart());
}, 240_000);

afterAll(async () => {
   await server?.close();
});

describe.skipIf(!NIGHTLY)(
   "the lifecycle, as /status and the version listing answer it",
   () => {
      it("matches the golden", () => {
         if (process.env.UPDATE_GOLDEN) {
            fs.mkdirSync(path.dirname(GOLDEN), { recursive: true });
            fs.writeFileSync(GOLDEN, JSON.stringify(golden, null, 3) + "\n");
         }
         const expected = JSON.parse(fs.readFileSync(GOLDEN, "utf8")) as Record<
            string,
            unknown
         >;
         expect(Object.keys(golden)).toEqual(Object.keys(expected));
         for (const name of Object.keys(expected)) {
            expect({ step: name, ...(golden[name] as object) }).toEqual({
               step: name,
               ...(expected[name] as object),
            });
         }
      });
   },
);
