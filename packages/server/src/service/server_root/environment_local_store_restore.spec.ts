// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PackageController } from "../../controller/package.controller";
import { EnvironmentStore } from "./environment_store";
import { installSettings } from "../../test_helpers/settings_env";
import { parseEnvironmentName, parsePackageName } from "../core/identity";
import { startedStore } from "../../test_helpers/started_store";
import { testRetrieval } from "../../test_helpers/test_retrieval";

/**
 * Where an UNVERSIONED package restores its serve bindings from the worker's
 * own materialization records when it (re)loads — the behaviour `main` had
 * before package versions, which the versions work must not widen:
 *
 *  - an environment created at runtime (over the API — how a control plane
 *    creates one) does not: a reinstall with no `manifestLocation` serves live
 *    until a build binds it, so a run the host never sanctioned is not served;
 *  - an environment reloaded from the database at startup does, so serving
 *    survives a restart.
 */

const FIXTURE = path.resolve(
   __dirname,
   "../../../tests/fixtures/persist-multi-level",
);
const ENV = "org___proj";
const PKG = "pkg___1.0.0";

let root: string;
let source: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "local-store-restore-")),
   );
   source = path.join(root, "source");
   fs.cpSync(FIXTURE, source, { recursive: true });
   // The fixture's sources are written as `#(materialize)` here, the line
   // Publisher reads.
   const model = path.join(source, "multi_level.malloy");
   fs.writeFileSync(
      model,
      fs
         .readFileSync(model, "utf8")
         .replace(/^#@ persist /gm, "#(materialize) "),
   );
   fs.mkdirSync(path.join(root, "server"));
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

/** Start a store as a boot does, with no variables set, so versioning is off. */
async function openStore(): Promise<EnvironmentStore> {
   restoreSettings?.();
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   return store;
}

async function closeStore() {
   if (!store) return;
   const internals = store as unknown as {
      storageManager: { close(): Promise<void> };
   };
   await internals.storageManager.close();
   store = undefined;
}

/**
 * A run of the package this worker committed locally, as an orchestrated
 * build whose finalize the host abandoned leaves behind: MANIFEST_FILE_READY
 * with an entry for the package's base source.
 */
async function commitLocalRun(current: EnvironmentStore) {
   const pkg = await current
      .getEnvironment(parseEnvironmentName(ENV))
      .then((e) => e.getPackage(parsePackageName(PKG)));
   const sources = Object.values(
      (pkg.getBuildPlan() as { sources?: Record<string, unknown> } | undefined)
         ?.sources ?? {},
   ) as { name: string; sourceEntityId: string }[];
   const base = sources.find((s) => s.name === "orders_base");
   expect(base).toBeDefined();
   const repository = (
      current as unknown as {
         storageManager: {
            getRepository(): {
               getEnvironmentByName(name: string): Promise<{ id: string }>;
               createMaterialization(
                  environmentId: string,
                  packageName: string,
                  status: string,
                  metadata: Record<string, unknown>,
               ): Promise<{ id: string }>;
               updateMaterialization(
                  id: string,
                  patch: Record<string, unknown>,
               ): Promise<unknown>;
            };
         };
      }
   ).storageManager.getRepository();
   const environment = await repository.getEnvironmentByName(ENV);
   const run = await repository.createMaterialization(
      environment.id,
      PKG,
      "PENDING",
      { mode: "orchestrated" },
   );
   await repository.updateMaterialization(run.id, {
      status: "MANIFEST_FILE_READY",
      manifest: {
         strict: true,
         entries: {
            [base!.sourceEntityId]: {
               sourceEntityId: base!.sourceEntityId,
               sourceName: "orders_base",
               physicalTableName: "host_gen_17_orders_base",
               connectionName: "duckdb",
            },
         },
      },
   });
}

describe("restoring an unversioned package's bindings from the local store", () => {
   it("an environment created at runtime serves a reinstalled package live, as main does", async () => {
      const current = await openStore();
      await current.addEnvironment({ name: ENV, connections: [] } as never);
      const packages = new PackageController(current, testRetrieval(current));
      const install = () =>
         packages.addPackage(ENV, {
            name: PKG,
            location: source,
            manifestLocation: null,
         } as never);

      const first = await install();
      expect(first.getOperationalFields().manifestBindingStatus).toBe(
         "unbound",
      );

      await commitLocalRun(current);

      // The host installs the same package again, still with no manifest:
      // nothing it sanctioned names that run, so nothing is bound to it.
      const again = await install();
      const metadata = again.getOperationalFields();
      expect(metadata.manifestBindingStatus).toBe("unbound");
      expect(metadata.manifestEntryCount ?? 0).toBe(0);
   });

   it("an environment reloaded from the database at startup restores them", async () => {
      const current = await openStore();
      await current.addEnvironment({ name: ENV, connections: [] } as never);
      await new PackageController(current, testRetrieval(current)).addPackage(
         ENV,
         {
            name: PKG,
            location: source,
            manifestLocation: null,
         } as never,
      );
      await commitLocalRun(current);
      await closeStore();

      // A restart: the environment comes back from the database, and the
      // package's last ready run is bound again on load.
      const restarted = await openStore();
      const pkg = await restarted
         .getEnvironment(parseEnvironmentName(ENV))
         .then((e) => e.getPackage(parsePackageName(PKG)));
      const metadata = pkg.getOperationalFields();
      expect(metadata.manifestBindingStatus).toBe("bound");
      expect(metadata.manifestEntryCount).toBe(1);
   });
});
