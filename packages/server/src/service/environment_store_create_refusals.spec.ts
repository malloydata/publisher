// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BadRequestError, internalErrorToHttpError } from "../errors";
import { EnvironmentStore } from "./server_root/environment_store";
import { installSettings } from "../test_helpers/settings_env";
import { startedStore } from "../test_helpers/started_store";

/**
 * An environment create whose package has no name or no location is a bad
 * request (400), never `404 PACKAGE_NOT_FOUND`, which says the environment
 * does not hold a package.
 */

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-create-refusals-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
});

afterEach(async () => {
   if (store) {
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

describe("an environment create with a malformed package", () => {
   for (const [label, pkg, message] of [
      [
         "no location",
         { name: "sales" },
         /^Package sales has no location specified$/,
      ],
      ["no name", { location: "/nowhere" }, /name/],
   ] as const) {
      it(`answers 400 for a package with ${label}`, async () => {
         store = startedStore(new EnvironmentStore(path.join(root, "server")));
         await store.finishedInitialization;
         const error = await store
            .addEnvironment({ name: "env", packages: [pkg] } as never)
            .then(
               () => undefined,
               (e: Error) => e,
            );
         expect(error).toBeInstanceOf(BadRequestError);
         const { status, json } = internalErrorToHttpError(error!, {
            log: false,
         });
         expect(status).toBe(400);
         expect(json).not.toMatchObject({ reason: "PACKAGE_NOT_FOUND" });
         expect(error!.message).toMatch(message);
         // Nothing is left behind under the environment's name.
         expect(store.getLoadedEnvironments()).toEqual([]);
      });
   }
});
