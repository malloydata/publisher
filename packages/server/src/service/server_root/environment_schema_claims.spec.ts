// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A server's store knows where a stored destination builds. What a claim does
// with that is schema_claims.spec.ts's.
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { catalogHash } from "../connections/types";
import { EnvironmentStore } from "./environment_store";

let root: string;
let store: EnvironmentStore;
let restoreSettings: () => void;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "environment-schema-claims-")),
   );
   restoreSettings = installSettings({ cwd: root }).restore;
   store = startedStore(new EnvironmentStore(root));
   await store.finishedInitialization;
});

afterEach(async () => {
   await store.storageManager.close().catch(() => undefined);
   restoreSettings();
   fs.rmSync(root, { recursive: true, force: true });
});

it("gives no package a schema a stored destination builds into", async () => {
   const repo = store.storageManager.getRepository();
   const { id: environmentId } = await repo.createEnvironment({
      name: "shop",
      path: path.join(root, "shop"),
   });
   const catalog = {
      postgresConnection: { host: "pg", databaseName: "lake" },
   };
   await repo.applyEnvironmentChange(environmentId, {
      storageDestinations: [
         {
            name: "dest",
            type: "ducklake",
            config: {
               name: "dest",
               type: "ducklake",
               ducklakeConnection: { catalog, destinationSchema: "stored" },
            },
         },
      ],
   });
   const claimOf = (schemaName: string) => ({
      environmentId,
      catalog: catalogHash({ catalog })!,
      schemaName,
      packageName: "app",
      takeUnowned: true,
   });
   expect(await repo.isDestinationSchema(claimOf("stored"))).toBe(true);
   expect(await repo.claimSchema(claimOf("stored"))).toBeNull();
   expect(await repo.claimSchema(claimOf("raw_shop"))).toMatchObject({
      packageName: "app",
   });
});
