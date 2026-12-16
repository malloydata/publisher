// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * P0 characterization (design-server-domain §5.2): which of today's locks
 * each environment, package and version operation takes, and in what
 * nesting, pinned by a golden. P1 (one object per identity) and P2a (locks as
 * fields) must leave this golden unchanged except where a phase says it
 * changes it; the point fixes change the entries labelled below.
 *
 * Each step runs alone on a settled server through the controllers (or the
 * store, for environments), and the recorder (test_helpers/domain_harness)
 * notes every grant and release of L0 (the environment's), L1 (its
 * connections'), L2 (a package's), L3 (a version's, the future `slot`), L3'
 * (a version folder's, the future `slotFiles`, rank 45), L4 (a package's table lock) and L5 (the owned-name lock). A
 * step's entry is each grant with the locks held at that moment before it,
 * `L2(sales) > L3(sales@1.0.0)`, deduplicated. Runs (L4, L5) are pinned by
 * materialization/run/run_characterization.spec.ts, not here.
 *
 * Regenerate after an intended change:
 *    UPDATE_GOLDEN=1 bun test src/service/domain_lock_trace_characterize.spec.ts
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import {
   bootDomainServer,
   type DomainServer,
   LockRecorder,
} from "../test_helpers/domain_harness";
import { parseEnvironmentName, parsePackageName } from "./identity";

const GOLDEN = path.join(
   import.meta.dir,
   "../testdata/domain_lock_trace.golden.json",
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
   const org = await s.environment("org");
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

   it("an environment reload holds L0, and takes L1 and each package's L2 under it, never L1 then L2", () => {
      expect(trace["environment reload"]).toEqual([
         "L0(dev)",
         "L0(dev) > L1(dev)",
         "L0(dev) > L2(u)",
      ]);
   });

   // characterizes current behaviour; F8 changes this (a PATCH and a delete
   // take the environment's lock, and a create the registry's).
   it("an environment PATCH takes L1 only, and a delete takes no lock", () => {
      expect(trace["environment PATCH, readme only"]).toEqual(["L1(org)"]);
      expect(trace["environment delete"]).toEqual([]);
   });

   // characterizes current behaviour; F9(i) changes this (composite 7:
   // package, then the old and new versions' locks).
   it("moving latest takes no lock", () => {
      expect(trace["set latest"]).toEqual([]);
   });

   // characterizes current behaviour; F13 changes this (the delete takes
   // every version's lock under the package's).
   it("a versioned package's delete takes L2 alone, no version's L3", () => {
      expect(trace["versioned package delete"]).toEqual(["L2(sales)"]);
   });

   it("a first publish takes L2 then the version's L3, then its folder's L3'; a later publish takes no L2", () => {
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

   // characterizes current behaviour; P2c changes this (the load, compile
   // and fetch move out of `slot`, and `slotFiles` folds into it).
   it("a manifest PUT on a cold version holds L3 across the load, which takes L3'", () => {
      expect(trace["manifest bind on a cold version"]).toEqual([
         "L3(sales@1.1.0)",
         "L3(sales@1.1.0) > L3'(sales@1.1.0)",
      ]);
   });

   // Composite 3 (environment -> connections -> package) is a legal nest; the
   // reverse, L1 under L2, never happens.
   it("no operation takes L1 while holding L2", () => {
      for (const entries of Object.values(trace)) {
         for (const entry of entries) {
            expect(entry).not.toMatch(/L2\([^)]*\).*> L1\(/);
         }
      }
   });
});
