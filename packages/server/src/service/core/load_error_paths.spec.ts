// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { backgroundWorkInFlight } from "./background_work";
import { EnvironmentStore } from "../server_root/environment_store";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parseEnvironmentName, parsePackageName } from "./identity";
import { startedStore } from "../../test_helpers/started_store";
import type { Environment } from "../environment/environment";
import { heldModel } from "../../test_helpers/spec_environment";

/**
 * A package whose model does not compile at boot is a /status `loadErrors`
 * entry, and its message names the file it failed in package-relative, as a
 * failed reload's does: never the server's root, its `publisher_data/`, a
 * staging folder, or the configured location the package was read from.
 */

const ENV = "org";
const GOOD = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;
const BROKEN = `source: numbers is duckdb.sql("SELECT 1 AS answer") extend {\n  dimension: nope is no_such_column\n}\n`;

let restoreSettings: (() => void) | undefined;
let root: string;
let store: EnvironmentStore | undefined;

afterEach(async () => {
   if (store) {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      const internals = store as unknown as {
         storageManager: { close(): Promise<void> };
      };
      await internals.storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

/**
 * `versioned`: the configured package is published as its version. `watched`:
 * its environment is watched, so it is mounted in place with no version, the
 * one way a configured package loads unversioned.
 */
function boot(
   mode: "versioned" | "watched",
   model: string | Record<string, string>,
   options: {
      /** Leave the root as `os.tmpdir()` spells it (macOS: `/var`, a symlink). */
      unresolvedRoot?: boolean;
      /** The configured location, instead of the package's source folder. */
      location?: string;
      /** Files beside the package, under `sources/`. */
      beside?: Record<string, string>;
   } = {},
) {
   const made = fs.mkdtempSync(path.join(os.tmpdir(), "load-error-paths-"));
   root = options.unresolvedRoot ? made : fs.realpathSync(made);
   const server = path.join(root, "server");
   const source = path.join(root, "sources", "broken");
   fs.mkdirSync(server, { recursive: true });
   writePackageFiles(
      source,
      typeof model === "string" ? { "model.malloy": model } : model,
      { manifest: { name: "broken", version: "1.0.0" } },
   );
   for (const [file, text] of Object.entries(options.beside ?? {})) {
      fs.mkdirSync(path.dirname(path.join(root, "sources", file)), {
         recursive: true,
      });
      fs.writeFileSync(path.join(root, "sources", file), text);
   }
   fs.writeFileSync(
      path.join(server, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [
                  { name: "broken", location: options.location ?? source },
               ],
               connections: [],
            },
         ],
      }),
   );
   restoreSettings = installSettings({
      env: mode === "watched" ? { PUBLISHER_WATCH: ENV } : {},
      cwd: server,
   }).restore;
   store = startedStore(new EnvironmentStore(server));
   return { server, source };
}

async function environment(): Promise<Environment> {
   await store!.finishedInitialization;
   return store!.getEnvironment(parseEnvironmentName(ENV), false);
}

async function messageOf(run: () => Promise<unknown>): Promise<string> {
   try {
      await run();
   } catch (error) {
      return error instanceof Error ? error.message : String(error);
   }
   throw new Error("expected the call to fail");
}

/** A broken copy of the package's files, as a publish would fetch them. */
function brokenSource(name: string, version: string): string {
   const dir = path.join(root, "sources", `${name}-${version}`);
   writePackageFiles(
      dir,
      { "model.malloy": BROKEN },
      { manifest: { name, version } },
   );
   return dir;
}

/** No absolute path, server root, data dir or source location in `text`. */
function expectNoServerPaths(text: string) {
   expect(text).not.toContain(root);
   expect(text).not.toContain(fs.realpathSync(root));
   expect(text).not.toContain("publisher_data");
   expect(text).not.toContain(".staging");
   expect(text).not.toContain("file://");
   expect(text).not.toMatch(/(^|[\s'"(])\/(private|var|tmp|Users|home)\//);
}

for (const mode of ["versioned", "watched"] as const) {
   describe(`load error paths (${mode})`, () => {
      it("names the failing file package-relative in a boot loadErrors entry", async () => {
         boot(mode, BROKEN);
         await store!.finishedInitialization;
         const status = await store!.getStatus();
         const entry = status.loadErrors?.find((e) => e.package === "broken");
         expect(entry?.message).toContain("model.malloy");
         expectNoServerPaths(entry?.message ?? "");
      });

      it("names it package-relative where the package resource is read", async () => {
         boot(mode, BROKEN);
         await store!.finishedInitialization;
         const environment = await store!.getEnvironment(
            parseEnvironmentName(ENV),
            false,
         );
         let message = "";
         try {
            await environment.getPackage(parsePackageName("broken"), false);
         } catch (error) {
            message = error instanceof Error ? error.message : String(error);
         }
         expect(message).toContain("model.malloy");
         expectNoServerPaths(message);
      });
   });
}

describe("load error paths beyond boot", () => {
   it("names the file package-relative in a failed reload and its stale loadErrors entry", async () => {
      boot("watched", GOOD);
      const env = await environment();
      await env.getPackage(parsePackageName("broken"), false);
      fs.writeFileSync(
         path.join(env.packageRoot("broken"), "model.malloy"),
         BROKEN,
      );
      const message = await messageOf(() =>
         env.getPackage(parsePackageName("broken"), true),
      );
      expect(message).toContain("model.malloy");
      expectNoServerPaths(message);
      const status = await store!.getStatus();
      const stale = status.loadErrors?.find((e) => e.stale === true);
      expect(stale?.message).toContain("model.malloy");
      expectNoServerPaths(stale?.message ?? "");
   });

   it("names the file package-relative in a refused unversioned install", async () => {
      boot("watched", GOOD);
      const env = await environment();
      const from = brokenSource("other", "1.0.0");
      const message = await messageOf(() =>
         env.installPackage("other", (staging) =>
            fs.promises.cp(from, staging, { recursive: true }),
         ),
      );
      expect(message).toContain("model.malloy");
      expectNoServerPaths(message);
   });

   it("names the file package-relative in a refused version publish", async () => {
      boot("versioned", GOOD);
      const env = await environment();
      const versions = env.getVersionService();
      if (!versions) throw new Error("versioning is not bound");
      const from = brokenSource("other", "1.0.0");
      const message = await messageOf(() =>
         versions.publish(
            "other",
            (staging) => fs.promises.cp(from, staging, { recursive: true }),
            { sourceLocation: from, promotion: "on-publish" },
         ),
      );
      expect(message).toContain("model.malloy");
      expectNoServerPaths(message);
   });

   for (const mode of ["versioned", "watched"] as const) {
      it(`names the file package-relative in compile diagnostics (${mode})`, async () => {
         boot(mode, GOOD);
         const env = await environment();
         for (const [scope, text] of [
            ["file", BROKEN],
            ["file", `import "missing.malloy"\n${GOOD}`],
            ["append", `run: numbers -> { group_by: nope }\n`],
         ] as const) {
            const { problems } = await env.compileSource(
               "broken",
               "model.malloy",
               text,
               false,
               undefined,
               scope,
            );
            expect(problems.length).toBeGreaterThan(0);
            for (const problem of problems) {
               expectNoServerPaths(problem.message);
               const url = (problem as { at?: { url?: string } }).at?.url;
               if (url !== undefined) expectNoServerPaths(url);
            }
         }
      });
   }
});

describe("load error paths: recompiles, outside paths and every load", () => {
   it("names the file package-relative on a save a reload refused, and serves the model before it", async () => {
      boot("watched", GOOD);
      const env = await environment();
      const pkg = await env.getPackage(parsePackageName("broken"), false);
      const before = (await heldModel(pkg, "model.malloy"))!.getModelDef();
      fs.writeFileSync(
         path.join(env.packageRoot("broken"), "model.malloy"),
         BROKEN,
      );
      const reloadError = await messageOf(() =>
         env.getPackage(parsePackageName("broken"), true),
      );
      expect(reloadError).toContain("model.malloy");
      expectNoServerPaths(reloadError);
      const stale = env.getStaleCompileErrors().get("broken")?.message ?? "";
      expect(stale).toContain("model.malloy");
      expectNoServerPaths(stale);
      const after = await env.getPackage(parsePackageName("broken"), false);
      expect((await heldModel(after, "model.malloy"))!.getModelDef()).toEqual(
         before,
      );
   });

   for (const mode of ["versioned", "watched"] as const) {
      it(`names an import outside the package as outside it (${mode})`, async () => {
         boot(
            mode,
            { "model.malloy": `import "../shared/x.malloy"\n${GOOD}` },
            {
               beside: {
                  "shared/x.malloy": `source: x is duckdb.sql("SELECT 1 AS a") extend { dimension: d is nope }\n`,
               },
            },
         );
         await store!.finishedInitialization;
         const status = await store!.getStatus();
         const entry = status.loadErrors?.find((e) => e.package === "broken");
         expect(entry?.message).toBeTruthy();
         expectNoServerPaths(entry?.message ?? "");
      });

      it(`names a configured location that does not exist by its package (${mode})`, async () => {
         const missing = path.join(os.tmpdir(), "no-such-publisher-location");
         boot(mode, GOOD, { location: missing });
         await store!.finishedInitialization;
         const status = await store!.getStatus();
         const entry = status.loadErrors?.find((e) => e.package === "broken");
         expect(entry?.message).toBeTruthy();
         expectNoServerPaths(entry?.message ?? "");
         expect(entry?.message).not.toContain(missing);
      });

      it(`names the file package-relative under a root spelled through a symlink (${mode})`, async () => {
         boot(mode, BROKEN, { unresolvedRoot: true });
         await store!.finishedInitialization;
         const status = await store!.getStatus();
         const entry = status.loadErrors?.find((e) => e.package === "broken");
         expect(entry?.message).toContain("model.malloy");
         expectNoServerPaths(entry?.message ?? "");
      });
   }

   it("names the file package-relative in a dry run", async () => {
      boot("versioned", GOOD);
      const env = await environment();
      const from = brokenSource("other", "1.0.0");
      const message = await messageOf(() =>
         env.dryRunInstall(
            "other",
            (staging) => fs.promises.cp(from, staging, { recursive: true }),
            { describe: () => undefined },
         ),
      );
      expect(message).toContain("model.malloy");
      expectNoServerPaths(message);
   });

   it("counts a dry run as background work, for the memory governor, from its download through its load", async () => {
      boot("versioned", GOOD);
      const env = await environment();
      const from = path.join(root, "sources", "counted");
      writePackageFiles(
         from,
         { "model.malloy": GOOD },
         { manifest: { name: "counted", version: "1.0.0" } },
      );
      // The check of the version the boot published is counted too.
      await inputChecksSettled(env, "broken", "1.0.0");
      const before = backgroundWorkInFlight();
      let duringDownload = -1;
      const duringLoad = await env.dryRunInstall(
         "counted",
         async (staging) => {
            duringDownload = backgroundWorkInFlight();
            await fs.promises.cp(from, staging, { recursive: true });
         },
         { describe: () => backgroundWorkInFlight() },
      );
      expect(duringDownload).toBeGreaterThan(before);
      expect(duringLoad).toBeGreaterThan(before);
   });

   it("judges a dry run as the version it would publish: two equal name=s are two tables only under scope: version", async () => {
      boot("versioned", GOOD);
      const env = await environment();
      const twoNamed = `##! experimental.persistence
source: raw is duckdb.sql("SELECT 1 AS x")
#(materialize) name="t"
source: a is raw -> { group_by: x }
#(materialize) name="t"
source: b is raw -> { select: x }
`;
      const dryRun = (scope: string) => {
         const dir = path.join(root, "sources", `twonamed-${scope}`);
         writePackageFiles(
            dir,
            { "model.malloy": twoNamed },
            {
               manifest: {
                  name: "twonamed",
                  version: "1.0.0",
                  materialization: { scope },
               },
            },
         );
         return env.dryRunInstall(
            "twonamed",
            (staging) => fs.promises.cp(dir, staging, { recursive: true }),
            { describe: () => "admitted" },
         );
      };
      expect(await dryRun("version")).toBe("admitted");
      expect(await messageOf(() => dryRun("package"))).toContain(
         "[materialization-table-collision]",
      );
   });

   it("names the file package-relative in an add from the environment's folder", async () => {
      const { server } = boot("watched", GOOD);
      const env = await environment();
      writePackageFiles(
         path.join(server, "publisher_data", ENV, "other"),
         { "model.malloy": BROKEN },
         { manifest: { name: "other", version: "1.0.0" } },
      );
      const message = await messageOf(() => env.addPackage("other"));
      expect(message).toContain("model.malloy");
      expectNoServerPaths(message);
   });

   it("names a file under a spaced directory decoded in a compile's at.url", async () => {
      boot("watched", { "model.malloy": GOOD, "sub dir/a b.malloy": GOOD });
      const env = await environment();
      const { problems } = await env.compileSource(
         "broken",
         "sub dir/a b.malloy",
         BROKEN,
         false,
         undefined,
         "file",
      );
      const urls = problems.map(
         (p) => (p as { at?: { url?: string } }).at?.url,
      );
      expect(urls).toContain("sub dir/a b.malloy");
   });
});
