// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// An environment update applies only to the environment its URL names, which
// is what a gateway authorizes by. A body naming another environment answers
// 400 before anything is looked up or changed, on /environments and on the
// legacy /projects alias alike.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { BadRequestError } from "../../errors";
import { API_PREFIX, buildRouteApp } from "../../test_helpers/route_app";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "../core/identity";

describe("PATCH an environment, over the real store", () => {
   let root: string;
   let store: EnvironmentStore;
   let restoreSettings: () => void;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "environment-update-target-")),
      );
      restoreSettings = installSettings({ env: {}, cwd: root }).restore;
      store = startedStore(new EnvironmentStore(root));
      await store.finishedInitialization;
      for (const name of ["a", "b"]) {
         await store.addEnvironment({ name, packages: [], connections: [] });
      }
   });

   afterEach(async () => {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      restoreSettings();
      fs.rmSync(root, { recursive: true, force: true });
   });

   const app = () => buildRouteApp({ environmentStore: store });
   const readmeOf = async (name: string) =>
      (await store.getEnvironment(parseEnvironmentName(name), false)).metadata
         ?.readme;

   it.each([
      ["/environments", `${API_PREFIX}/environments/a`],
      ["/projects", `${API_PREFIX}/projects/a`],
   ])(
      "refuses a body naming another environment, and changes neither (%s)",
      async (_label, url) => {
         const res = await request(app())
            .patch(url)
            .send({ name: "b", readme: "changed" });
         expect(res.status).toBe(400);
         expect(await readmeOf("a")).not.toBe("changed");
         expect(await readmeOf("b")).not.toBe("changed");
      },
   );

   it("refuses a body that renames the environment only by letter case", async () => {
      const res = await request(app())
         .patch(`${API_PREFIX}/environments/a`)
         .send({ name: "A", readme: "changed" });
      expect(res.status).toBe(400);
   });

   it.each([
      ["names it", { name: "a", readme: "changed" }],
      ["omits the name", { readme: "changed" }],
   ])(
      "updates the environment the URL names when the body %s",
      async (_label, body) => {
         const res = await request(app())
            .patch(`${API_PREFIX}/environments/a`)
            .send(body);
         expect(res.status).toBe(200);
         expect(await readmeOf("a")).toBe("changed");
         expect(await readmeOf("b")).not.toBe("changed");
      },
   );

   it("says a non-string body name must be a string", async () => {
      await expect(
         store.updateEnvironment("a", { name: 7 } as never),
      ).rejects.toThrow("The body's name must be a string.");
   });

   it("quotes both names in a mismatch", async () => {
      await expect(
         store.updateEnvironment("a", { name: 'b"c' } as never),
      ).rejects.toThrow(
         'The body names environment "b\\"c", but the URL names "a".',
      );
   });

   it("refuses a mismatch before waiting on anything else", async () => {
      await expect(
         store.updateEnvironment("a", { name: "b" } as never),
      ).rejects.toBeInstanceOf(BadRequestError);
   });
});
