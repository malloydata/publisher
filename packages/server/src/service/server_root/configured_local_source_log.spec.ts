// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A config that cannot be read answers "no local source" to check mode, and
// says why in a log line, so a malformed config does not look like a package
// published from a remote location.
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { EnvironmentStore } from "./environment_store";

const restores: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const r of restores.splice(0)) r.mockRestore();
});

describe("configuredLocalSource over a config it cannot read", () => {
   it("answers undefined and logs a warning with the package and the error code", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const reload = spyOn(
         EnvironmentStore,
         "reloadEnvironmentManifest",
      ).mockImplementation(async () => {
         throw Object.assign(new Error("Unexpected token } in JSON"), {
            code: "E_CONFIG",
         });
      });
      restores.push(warn, reload);
      const answer =
         await EnvironmentStore.prototype.configuredLocalSource.call(
            { serverRootPath: "/nowhere" } as unknown as EnvironmentStore,
            "env",
            "pkg",
         );
      expect(answer).toBeUndefined();
      expect(warn.mock.calls as unknown[]).toEqual([
         [
            "Could not read the config for a package's local source",
            { environmentName: "env", packageName: "pkg", code: "E_CONFIG" },
         ],
      ]);
   });
});
