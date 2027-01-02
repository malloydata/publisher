// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment's `tableMoves`: written by a create, an update and the config file, kept
 * with the environment, and `refuse` wherever nothing says otherwise.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BadRequestError, FrozenConfigError } from "../../errors";
import { logger } from "../../logger";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName } from "../core/identity";
import { EnvironmentStore } from "./environment_store";

const ENV = "moves_env";
const CHANGED = "The environment's tableMoves changed";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "table-moves-")),
   );
   fs.mkdirSync(path.join(root, "server"));
});
afterEach(async () => {
   await close();
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

async function close() {
   const current = store;
   store = undefined;
   for (const env of current?.getLoadedEnvironments() ?? []) {
      await env.closeAllConnections();
   }
   await (
      current as unknown as
         | { storageManager: { close(): Promise<void> } }
         | undefined
   )?.storageManager.close();
}

/** The server started over the root, with `config` as its file. */
async function start(config?: object): Promise<EnvironmentStore> {
   await close();
   restoreSettings?.();
   const file = path.join(root, "server", "publisher.config.json");
   if (config) {
      fs.writeFileSync(file, JSON.stringify(config));
      const folder = path.join(root, "server", "pkg");
      fs.mkdirSync(folder, { recursive: true });
      fs.writeFileSync(
         path.join(folder, "publisher.json"),
         JSON.stringify({ name: "pkg", version: "1.0.0" }),
      );
   } else fs.rmSync(file, { force: true });
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
   }).restore;
   store = startedStore(new EnvironmentStore(path.join(root, "server")));
   await store.finishedInitialization;
   return store;
}

const environment = (tableMoves?: unknown) => ({
   name: ENV,
   packages: [],
   connections: [],
   ...(tableMoves !== undefined && { tableMoves }),
});
/** The environment as the file names it: one without a package is skipped. */
const inFile = (tableMoves?: unknown) => ({
   ...environment(tableMoves),
   packages: [{ name: "pkg", location: "./pkg" }],
});
const patch = (fields: object) =>
   store!.updateEnvironment(ENV, { name: ENV, ...fields } as never);

/** What a GET answers, which has to be what the running environment goes by. */
async function shown() {
   const env = await store!.getEnvironment(parseEnvironmentName(ENV));
   const { tableMoves } = await env.serialize();
   expect(tableMoves).toBe(env.tableMoves());
   return tableMoves;
}

it("is refuse for an environment that does not say it", async () => {
   await start();
   await store!.addEnvironment(environment() as never);
   expect(await shown()).toBe("refuse");
});

it("is kept over a restart, and by an update that does not carry it", async () => {
   await start();
   await store!.addEnvironment(environment("follow") as never);
   expect(await shown()).toBe("follow");
   await start();
   expect(await shown()).toBe("follow");
   await patch({ readme: "hello" });
   expect(await shown()).toBe("follow");
   await patch({ connections: [] });
   expect(await shown()).toBe("follow");
   await patch({ tableMoves: "refuse" });
   expect(await shown()).toBe("refuse");
   await start();
   expect(await shown()).toBe("refuse");
});

it("logs a change once, and a write of the same value not at all", async () => {
   await start();
   await store!.addEnvironment(environment() as never);
   const info = spyOn(logger, "info");
   try {
      await patch({ tableMoves: "follow" });
      await patch({ tableMoves: "follow", readme: "hello" });
      const lines = (info.mock.calls as unknown[][]).filter(
         ([message]) => message === CHANGED,
      );
      expect(lines).toEqual([
         [CHANGED, { environmentName: ENV, from: "refuse", to: "follow" }],
      ]);
   } finally {
      info.mockRestore();
   }
});

it("refuses another value and changes nothing of the request", async () => {
   await start();
   for (const value of ["Follow", "", null, true, ["follow"]]) {
      await expect(
         store!.addEnvironment(environment(value) as never),
      ).rejects.toThrow(BadRequestError);
   }
   await store!.addEnvironment(environment("follow") as never);
   await expect(patch({ tableMoves: "no", readme: "hello" })).rejects.toThrow(
      '`tableMoves` must be "refuse" or "follow".',
   );
   expect(await shown()).toBe("follow");
   const env = await store!.getEnvironment(parseEnvironmentName(ENV));
   expect((await env.serialize()).readme ?? "").toBe("");
});

it("is what the config file says for an environment that it names", async () => {
   await start({ environments: [inFile("follow")] });
   expect(await shown()).toBe("follow");
   await start({ environments: [inFile("follow")] });
   expect(await shown()).toBe("follow");
   // Taking the key out turns it off.
   await start({ environments: [inFile()] });
   expect(await shown()).toBe("refuse");
   await patch({ tableMoves: "follow" });
   await start({ environments: [inFile()] });
   expect(await shown()).toBe("refuse");
});

it("never follows for a value in the file that it does not know", async () => {
   await start({ environments: [inFile("follow")] });
   await start({ environments: [inFile("sometimes")] });
   const env = store!
      .getLoadedEnvironments()
      .find((loaded) => loaded.getEnvironmentName?.() === ENV);
   expect(env?.tableMoves() ?? "refuse").toBe("refuse");
   expect(JSON.stringify((await store!.getStatus()).loadErrors)).toContain(
      "tableMoves",
   );
});

it("is not edited under a frozen config", async () => {
   await start({ frozenConfig: true, environments: [inFile("follow")] });
   await expect(patch({ tableMoves: "refuse" })).rejects.toThrow(
      FrozenConfigError,
   );
   expect(await shown()).toBe("follow");
});
