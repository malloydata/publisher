// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { internalErrorToHttpError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

// A write to an open file that fills the volume fails at `write`, whose errno
// error names no path. The environment's README writes attach their target,
// so the 500 says which file the space ran out on.

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "readme-enospc-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
});

afterEach(async () => {
   const internals = store as unknown as {
      storageManager: { close(): Promise<void> };
   };
   await internals?.storageManager.close();
   store = undefined;
   restoreSettings?.();
   fs.rmSync(root, { recursive: true, force: true });
});

/** Makes a write to a README.md fail as a full volume does: ENOSPC at `write`, no path. */
function readmeWritesRunOutOfSpace() {
   const writeFile = fs.promises.writeFile.bind(fs.promises);
   return spyOn(fs.promises, "writeFile").mockImplementation(((
      file: fs.PathLike | fs.promises.FileHandle,
      ...rest: unknown[]
   ) => {
      if (String(file).endsWith("README.md")) {
         const error = new Error(
            "ENOSPC: no space left on device, write",
         ) as NodeJS.ErrnoException;
         error.code = "ENOSPC";
         error.syscall = "write";
         error.errno = -28;
         return Promise.reject(error);
      }
      return (writeFile as (...args: unknown[]) => Promise<void>)(
         file,
         ...rest,
      );
   }) as typeof fs.promises.writeFile);
}

async function failureOf(write: () => Promise<unknown>): Promise<Error> {
   try {
      await write();
   } catch (error) {
      return error as Error;
   }
   throw new Error("the write did not fail");
}

describe("an environment README write that runs out of space", () => {
   it("names the README it was writing when the environment is created", async () => {
      const spy = readmeWritesRunOutOfSpace();
      try {
         const error = await failureOf(() =>
            store!.addEnvironment({ name: "env1", readme: "# hi" } as never),
         );
         const { json } = internalErrorToHttpError(error, { log: false });
         expect(json.message).toContain("ENOSPC");
         expect(json.message).toContain(
            path.join(root, "server", "publisher_data", "env1", "README.md"),
         );
         expect(json.message).toContain("Free space");
      } finally {
         spy.mockRestore();
      }
   });

   it("names the README it was writing when the environment is updated", async () => {
      await store!.addEnvironment({ name: "env1" } as never);
      const spy = readmeWritesRunOutOfSpace();
      try {
         const error = await failureOf(() =>
            store!.updateEnvironment("env1", { readme: "# hi" } as never),
         );
         const { json } = internalErrorToHttpError(error, { log: false });
         expect(json.message).toContain("ENOSPC");
         expect(json.message).toContain("README.md'");
         expect(json.message).toContain("Free space");
      } finally {
         spy.mockRestore();
      }
   });
});
