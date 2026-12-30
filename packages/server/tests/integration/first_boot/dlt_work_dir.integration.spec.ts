// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The boot prepares the dlt work directory, which refuses every pull until then.
 * A server with no `dlt.command` makes no directory.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { buildApp } from "../../../src/boot/main_server";
import * as workDirs from "../../../src/service/ingest/work_dir";
import { Settings } from "../../../src/settings";
import {
   dltFlags,
   installSettings,
} from "../../../src/test_helpers/settings_env";

/** What the work directory holds once a boot has prepared it; undefined when there is none. */
async function preparedWith(
   command: string[] | undefined,
): Promise<string[] | undefined> {
   // Its own root, or the store opens publisher.db in the working directory.
   const root = mkdtempSync(join(tmpdir(), "publisher-dlt-boot-"));
   const workDir = join(root, "dlt");
   const { restore } = installSettings({
      env: { PUBLISHER_ROOT: root, PUBLISHER_ADMIN_API_ENABLED: "false" },
      argv: dltFlags({ command, workDir }),
   });
   const prepare = spyOn(workDirs, "prepareWorkDir");
   let closing = async (): Promise<void> => undefined;
   try {
      const { environmentStore } = await buildApp(Settings.current());
      closing = async () => {
         await environmentStore.finishedInitialization.catch(() => undefined);
         await environmentStore.storageManager.close();
      };
      expect(prepare).toHaveBeenCalledTimes(1);
      await prepare.mock.results[0].value;
      return existsSync(workDir) ? readdirSync(workDir).sort() : undefined;
   } finally {
      await closing();
      prepare.mockRestore();
      restore();
      rmSync(root, { recursive: true, force: true });
   }
}

describe("the dlt work directory, at boot", () => {
   // Windows has no modes, and a server there refuses dlt.command.
   it.skipIf(process.platform === "win32")(
      "is made when dlt.command is set",
      async () => {
         expect(await preparedWith(["uv"])).toEqual(["host", "staging"]);
      },
   );

   it("is not made when dlt.command is unset", async () => {
      expect(await preparedWith(undefined)).toBeUndefined();
   });
});
