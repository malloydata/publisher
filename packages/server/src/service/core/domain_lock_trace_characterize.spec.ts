// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P0 characterization (docs/design/server-domain.md §5.2): which of today's locks
 * each environment, package and version operation takes, and in what
 * nesting, pinned by a golden. SD-P1 (one object per identity) and SD-P2a (locks
 * as fields) must leave this golden unchanged except where a phase says it
 * changes it. The entries labelled below are pinned as 0.26.1's point fixes
 * (SD-F8, SD-F9(i), SD-F13) left them.
 *
 * Each step runs alone on a settled server through the controllers (or the
 * store, for environments), and the recorder (test_helpers/domain_harness)
 * notes every grant and release of SD-L0 (the environment's), SD-L1 (its
 * connections'), SD-L2 (a package's), SD-L3 (a version's, the future
 * `versionSlot`), SD-L3' (a version folder's, the future `versionSlotFiles`,
 * rank 45), SD-L4 (a package's table lock) and SD-L5 (the owned-name lock),
 * recorded without the prefix (`L2`). A step's entry is each grant with the locks held at that moment before it,
 * `L2(sales) > L3(sales@1.0.0)`, deduplicated. Runs (SD-L4, SD-L5) are pinned by
 * materialization/run/run_characterization.spec.ts, not here.
 *
 * Regenerate after an intended change:
 *    UPDATE_GOLDEN=1 bun test src/service/core/domain_lock_trace_characterize.spec.ts
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import {
   bootDomainServer,
   type DomainServer,
   LockRecorder,
} from "../../test_helpers/domain_harness";
import { parseEnvironmentName, parsePackageName } from "./identity";

const GOLDEN = path.join(
   import.meta.dir,
   "../../testdata/domain_lock_trace.golden.json",
);

let server: DomainServer;
let recorder: LockRecorder;
/** Each step's nesting, in the order the steps ran. */
const trace: Record<string, string[]> = {};

function manifestFile(): string {
   const file = path.join(server.root, "manifest.json");
   fs.writeFileSync(
      file,
      JSON.stringify({ builtAt: "2026-01-01T00:00:00.000Z", entries: {} }),
   );
   return file;
}

async function step(name: string, fn: () => Promise<unknown>): Promise<void> {
   await server.settle();
   recorder.clear();
   await fn();
   await server.settle();
   trace[name] = recorder.nesting();
}

beforeAll(async () => {
   server = await bootDomainServer(
      [
         { name: "dev", packages: ["u"] },
         { name: "org", packages: ["anchor"] },
      ],
      // `dev` is mounted in place, unversioned; `org` publishes versions.
      { PUBLISHER_WATCH: "dev", PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   );
   recorder = new LockRecorder();
   recorder.attachStore(server.store);
   const s = server;

   // Environments.
   await step("environment reload", () =>
      s.store.getEnvironment(parseEnvironmentName("dev"), true),
   );
   await step("environment PATCH, readme only", () =>
      s.store.updateEnvironment("org", { name: "org", readme: "r" } as never),
   );
   await step("environment PATCH, connections, with a package loaded", () =>
      s.store.updateEnvironment("dev", {
         name: "dev",
         connections: [],
      } as never),
   );
   await step(
      "environment PATCH adding a connection, with a package loaded",
      () =>
         s.store.updateEnvironment("dev", {
            name: "dev",
            connections: [
               {
                  name: "side",
                  type: "duckdb",
                  duckdbConnection: { setupSQL: "SELECT 1" },
               },
            ],
         } as never),
   );
   await step("environment create", () =>
      s.store.addEnvironment({ name: "fresh", connections: [] } as never),
   );
   await step("environment delete", () => s.store.deleteEnvironment("fresh"));

   // An unversioned package.
   const dev = await s.environment("dev");
   await step("unversioned reload", () => s.packages.reloadPackage("dev", "u"));
   fs.cpSync(s.source("w"), path.join(dev.getEnvironmentPath(), "w"), {
      recursive: true,
   });
   await step("unversioned add", () =>
      s.packages.addPackage("dev", { name: "w" }),
   );
   await step("unversioned PATCH", () =>
      s.packages.updatePackage("dev", "w", { name: "w", description: "x" }),
   );
   await step("unversioned read, resident", () =>
      dev.getPackage(parsePackageName("w"), false),
   );
   await step("unversioned delete", () => s.packages.deletePackage("dev", "w"));

   // A versioned package.
   await step("first publish", () =>
      s.packages.addPackage("org", {
         name: "sales",
         location: s.source("sales", "1.0.0"),
      }),
   );
   await step("second publish", () =>
      s.packages.addPackage("org", {
         name: "sales",
         location: s.source("sales", "1.1.0"),
      }),
   );
   await step("set latest", () =>
      s.versions.setLatest("org", "sales", { version: "1.0.0" }),
   );
   await step("archive", () =>
      s.versions.updateVersion("org", "sales", "1.1.0", { archived: true }),
   );
   await step("unarchive", () =>
      s.versions.updateVersion("org", "sales", "1.1.0", { archived: false }),
   );
   const manifest = manifestFile();
   const org = await s.environment("org");
   // A loaded version holding the contract this server captured, bound to
   // a host's manifest naming no contract location: the bind serves a copy
   // loaded again, which sets the capture aside. Its folder is removed
   // first, so that load's restore (the one load step that takes a lock)
   // shows where the load runs.
   fs.rmSync(path.join(org.getEnvironmentPath(), "sales", "1.0.0"), {
      recursive: true,
   });
   await step("manifest bind", () =>
      s.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: manifest,
      }),
   );
   await step("manifest clear", () =>
      s.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: null,
      }),
   );
   org.unloadVersionForMemory("sales", "1.1.0");
   await step("manifest bind on a cold version", () =>
      s.versions.setManifest("org", "sales", "1.1.0", {
         manifestLocation: manifest,
      }),
   );
   await step("manifest clear on a version the bind loaded", () =>
      s.versions.setManifest("org", "sales", "1.1.0", {
         manifestLocation: null,
      }),
   );
   org.unloadVersionForMemory("sales", "1.1.0");
   fs.rmSync(path.join(org.getEnvironmentPath(), "sales", "1.1.0"), {
      recursive: true,
   });
   await step("manifest bind on a cold version whose folder is missing", () =>
      s.versions.setManifest("org", "sales", "1.1.0", {
         manifestLocation: manifest,
      }),
   );
   await step("re-check a version's inputs", () =>
      org.recheckVersion("sales", "1.0.0", "route"),
   );
   await step("reload of a published version", () =>
      s.packages.reloadPackage("org", "sales"),
   );
   await step("version delete", () =>
      s.versions.deleteVersion("org", "sales", "1.1.0"),
   );
   await step("versioned package delete", () =>
      s.packages.deletePackage("org", "sales"),
   );

   // An unversioned package's first published version (composite 4).
   fs.cpSync(
      s.source("legacy"),
      path.join(org.getEnvironmentPath(), "legacy"),
      {
         recursive: true,
      },
   );
   await s.packages.addPackage("org", { name: "legacy" });
   await step("first publish over an unversioned package", () =>
      s.packages.addPackage("org", {
         name: "legacy",
         location: s.source("legacy", "1.0.0"),
      }),
   );
}, 180_000);

afterAll(async () => {
   recorder?.detach();
   await server?.close();
});

describe("the locks each operation takes", () => {
   it("match the golden", () => {
      if (process.env.UPDATE_GOLDEN) {
         fs.mkdirSync(path.dirname(GOLDEN), { recursive: true });
         fs.writeFileSync(GOLDEN, JSON.stringify(trace, null, 3) + "\n");
      }
      expect(trace).toEqual(JSON.parse(fs.readFileSync(GOLDEN, "utf8")));
   });

   it("an environment reload holds SD-L0, and takes SD-L1 and each package's SD-L2 under it, never SD-L1 then SD-L2", () => {
      expect(trace["environment reload"]).toEqual([
         "L0(dev)",
         "L0(dev) > L1(dev)",
         "L0(dev) > L2(u)",
      ]);
   });

   // SD-F8 (0.26.1, #2632): create, PATCH and delete take the
   // environment's SD-L0, keyed by its folded name; a PATCH and a create take SD-L1
   // under it.
   it("an environment create, PATCH and delete take SD-L0, and a create or PATCH takes SD-L1 under it", () => {
      expect(trace["environment PATCH, readme only"]).toEqual([
         "L0(org)",
         "L0(org) > L1(org)",
      ]);
      expect(trace["environment create"]).toEqual([
         "L0(fresh)",
         "L0(fresh) > L1(fresh)",
      ]);
      expect(trace["environment delete"]).toEqual(["L0(fresh)"]);
   });

   // SD-F9(i) (0.26.1, #2632): moving latest holds the package's SD-L2.
   // Composite 7's version locks (package -> slot(old), slot(new)) are not
   // taken yet.
   it("moving latest takes the package's SD-L2 alone", () => {
      expect(trace["set latest"]).toEqual(["L2(sales)"]);
   });

   // SD-F13 (0.26.1, #2632): the delete takes every version's SD-L3 under the
   // package's SD-L2 before it removes anything.
   it("a versioned package's delete takes each remaining version's SD-L3 under SD-L2", () => {
      expect(trace["versioned package delete"]).toEqual([
         "L2(sales)",
         "L2(sales) > L3(sales@1.0.0)",
      ]);
   });

   it("a first publish takes SD-L2 then the version's SD-L3, then its folder's SD-L3'; a later publish takes no SD-L2", () => {
      expect(trace["first publish"]).toEqual([
         "L2(sales)",
         "L2(sales) > L3(sales@1.0.0)",
         "L2(sales) > L3(sales@1.0.0) > L3'(sales@1.0.0)",
      ]);
      expect(trace["second publish"]).toEqual([
         "L3(sales@1.1.0)",
         "L3(sales@1.1.0) > L3'(sales@1.1.0)",
      ]);
   });

   // SD-P2c: a manifest PUT loads a cold version before it takes the
   // version's SD-L3, and a load takes the folder's SD-L3' only to place a
   // folder it fetched again, fetching it holding no lock. So the bind's
   // SD-L3 nests nothing, and a restore's SD-L3' is taken on its own.
   // SD-P2c: a warm manifest bind whose copy holds a captured contract
   // loads its capture-aside copy off the cache before it takes the
   // version's SD-L3, so the load's restore takes SD-L3' on its own. Before
   // SD-P2c moved it, the load ran under SD-L3 ("L3 > L3'").
   it("a warm manifest PUT that sets a captured contract aside loads before SD-L3", () => {
      expect(trace["manifest bind"]).toEqual([
         "L3'(sales@1.0.0)",
         "L3(sales@1.0.0)",
      ]);
   });

   it("a manifest PUT on a cold version loads it before SD-L3, which then nests nothing", () => {
      expect(trace["manifest bind on a cold version"]).toEqual([
         "L3(sales@1.1.0)",
      ]);
      expect(
         trace["manifest bind on a cold version whose folder is missing"],
      ).toEqual(["L3'(sales@1.1.0)", "L3(sales@1.1.0)"]);
   });

   // SD-P2c: the re-check still loads under SD-L2 then SD-L3 (out of
   // SD-P2c's scope), but its load no longer takes the folder's SD-L3': the
   // folder is in place, and a load takes SD-L3' only to place a folder it
   // fetched again. Until SD-P2c this entry also held
   // "L2(sales) > L3(sales@1.0.0) > L3'(sales@1.0.0)".
   it("a re-check of a version's inputs takes SD-L3 under SD-L2, and no SD-L3' for a folder in place", () => {
      expect(trace["re-check a version's inputs"]).toEqual([
         "L2(sales)",
         "L2(sales) > L3(sales@1.0.0)",
      ]);
   });

   // Composite 3 (environment -> connections -> package) is a legal nest; the
   // reverse, SD-L1 under SD-L2, never happens.
   it("no operation takes SD-L1 while holding SD-L2", () => {
      for (const entries of Object.values(trace)) {
         for (const entry of entries) {
            expect(entry).not.toMatch(/L2\([^)]*\).*> L1\(/);
         }
      }
   });
});
