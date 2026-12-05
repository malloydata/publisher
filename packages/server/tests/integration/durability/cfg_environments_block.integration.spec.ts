// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row cfg-environments-block (by design): the `environments`
 * block of publisher.config.json seeds the store on a first boot and on
 * --initialize-storage, and on no other boot. After that the store wins:
 * an edit to the block is not picked up by a restart, and what was created
 * over the API is kept. --initialize-storage rebuilds the store from the
 * config as it now reads (docs/configuration.md, "Environment variables in
 * the config"; EnvironmentStore.start).
 *
 * The scenario, on one server root with real processes:
 *   1. config A (environment `alpha` with package `one`), first boot; an
 *      environment `viaapi` is then created over the API;
 *   2. stop; edit the config: `alpha` gains package `two`, and environment
 *      `beta` is added;
 *   3. restart without init: the listing is unchanged (alpha with `one`,
 *      viaapi), nothing of the edit is there;
 *   4. restart with init: the listing is the config's (alpha with one and
 *      two, beta), and `viaapi` is gone.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   pollUntil,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { boot, get, post, settle } from "./helpers";

type Listing = Record<string, string[]>;

let root: string;
const cleanups: (() => void)[] = [];
let one: string;
let two: string;
let configFile: string;
let server: SpawnedServer | undefined;

const configWith = (environments: unknown[]) =>
   JSON.stringify({ frozenConfig: false, environments });
const env = (name: string, packages: { name: string; location: string }[]) => ({
   name,
   packages,
   connections: [],
});

/** Boot on the root and wait until it serves; returns the ready line. */
async function bootAndServe(init: boolean): Promise<string> {
   server = await boot(root, { init });
   const settled = await settle(server);
   if (settled.state !== "ready") {
      throw new Error(`boot did not become ready: ${JSON.stringify(settled)}`);
   }
   return settled.line;
}

/** A clean stop: SIGTERM, then wait for the process to be gone. */
async function stopCleanly(): Promise<void> {
   const s = server;
   if (!s) return;
   s.proc.kill("SIGTERM");
   if (!(await pollUntil(() => s.exited(), 30_000, 50))) {
      throw new Error("the server did not exit on SIGTERM");
   }
   server = undefined;
}

/** Environment name to its package names, as the server lists them. */
async function listing(): Promise<Listing> {
   const s = server!;
   const envs = await get(s, "/api/v0/environments");
   expect(envs.status).toBe(200);
   const out: Listing = {};
   for (const e of envs.body as { name: string }[]) {
      const pkgs = await get(s, `/api/v0/environments/${e.name}/packages`);
      expect(pkgs.status).toBe(200);
      out[e.name] = (pkgs.body as { name: string }[]).map((p) => p.name).sort();
   }
   return out;
}

beforeAll(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "cfg-environments-block-"));
   for (const name of ["one", "two"]) {
      const pkg = writeSourcePackage(name);
      cleanups.push(pkg.cleanup);
      if (name === "one") one = pkg.dir;
      else two = pkg.dir;
   }
   configFile = path.join(root, "publisher.config.json");
});

afterAll(async () => {
   await server?.stop();
   for (const cleanup of cleanups) cleanup();
   fs.rmSync(root, { recursive: true, force: true });
});

describe("cfg-environments-block: the config seeds the store; the store wins after", () => {
   let afterRestart: Listing;

   it("first boot serves config A, and an environment created over the API is kept", async () => {
      fs.writeFileSync(
         configFile,
         configWith([env("alpha", [{ name: "one", location: one }])]),
      );
      await bootAndServe(false);
      expect(await listing()).toEqual({ alpha: ["one"] });
      const created = await post(server!, "/api/v0/environments", {
         name: "viaapi",
         packages: [],
         connections: [],
      });
      expect(created.status).toBe(200);
      expect(await listing()).toEqual({ alpha: ["one"], viaapi: [] });
      await stopCleanly();
   });

   it("a restart without init ignores an edited environments block and keeps what the store holds", async () => {
      // The setup step: the file really differs from what the store was seeded with.
      fs.writeFileSync(
         configFile,
         configWith([
            env("alpha", [
               { name: "one", location: one },
               { name: "two", location: two },
            ]),
            env("beta", [{ name: "two", location: two }]),
         ]),
      );
      expect(fs.readFileSync(configFile, "utf8")).toContain('"beta"');

      await bootAndServe(false);
      afterRestart = await listing();
      await stopCleanly();

      expect(afterRestart).toEqual({ alpha: ["one"], viaapi: [] });
   });

   it("a restart with --initialize-storage rebuilds the store from the edited config", async () => {
      expect(afterRestart).toBeDefined();
      await bootAndServe(true);
      const rebuilt = await listing();
      await stopCleanly();

      expect(rebuilt).toEqual({ alpha: ["one", "two"], beta: ["two"] });
   });
});
