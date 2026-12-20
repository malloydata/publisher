// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parseEnvironmentName } from "../core/identity";
import { packageLoadProblems } from "./environment_store";
import { startedStore } from "../../test_helpers/started_store";

/**
 * A configured package boot publishes as a version, refused for its
 * `#(extract)` declarations, reports each finding on /status
 * (`loadErrors[].extractFindings`), as a publish over the API does: a
 * hand-written extract's, and a retired `storage=` declaration's.
 */

const ENV = "org";

/** The variables a case sets; the store starts with them and no others. */
let env: Record<string, string>;
let restoreSettings: (() => void) | undefined;

let root: string;
let store: EnvironmentStore | undefined;

beforeEach(() => {
   env = {};
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "config-versions-")),
   );
   fs.mkdirSync(path.join(root, "server"));
});

afterEach(async () => {
   await closeStore();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

/** Start a store as a boot does: settings read from `env` and the config, then the store. */
async function openStore(): Promise<EnvironmentStore> {
   restoreSettings?.();
   restoreSettings = installSettings({
      env,
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   return store;
}

async function closeStore() {
   if (!store) return;
   for (const environment of store.getLoadedEnvironments()) {
      await environment.closeAllConnections();
   }
   const internals = store as unknown as {
      storageManager: { close(): Promise<void> };
   };
   await internals.storageManager.close();
   store = undefined;
}

function source(name: string, model: string): string {
   const dir = path.join(root, "sources", name);
   writePackageFiles(
      dir,
      { "m.malloy": model },
      { manifest: { name, version: "1.0.0" } },
   );
   return dir;
}

function configure(packages: { name: string; location: string }[]) {
   fs.writeFileSync(
      path.join(root, "server", "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [{ name: ENV, packages, connections: [] }],
      }),
   );
}

describe("a configured package refused for its extract declarations at boot", () => {
   it("lists each finding on /status, for a hand-written extract and a retired storage= declaration", async () => {
      configure([
         {
            name: "hand",
            location: source(
               "hand",
               `#(extract) into="lake.orders"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
            ),
         },
         {
            name: "retired",
            location: source(
               "retired",
               `#(materialize) storage="lake" refresh="incremental" watermark="seq" merge_key="id,seq"\nsource: orders is duckdb.sql("SELECT 1 AS id, 2 AS seq") -> { select: id, seq }\n`,
            ),
         },
      ]);
      const s = await openStore();
      const environment = await s.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      const findings = Object.fromEntries(
         packageLoadProblems(ENV, environment).map((p) => [
            p.package,
            p.extractFindings,
         ]),
      );
      expect(findings).toEqual({
         hand: [
            {
               code: "extract-destination-unconfigured",
               modelPath: "m.malloy",
               line: 2,
               message:
                  "lake.orders: lake is not a connection this environment configures (it may still be being created): configure the managed database lake, or name one this environment has in into=",
               connection: "lake",
               into: { connection: "lake", table: "orders" },
            },
         ],
         retired: [
            {
               // A retired storage= answers 0.28's code until 0.30.0.
               code: "storage-retired",
               modelPath: "m.malloy",
               line: 2,
               message:
                  '#(materialize) storage="lake" on orders is retired: write `#(extract) into="<the managed DuckLake connection over lake>.m__orders__a62d" refresh="incremental" watermark="seq" merge_key="id,seq"` in its place.',
            },
         ],
      });
   });
});
