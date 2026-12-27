// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   pollUntil,
   spawnServer,
   type SpawnedServer,
} from "../../harness/spawn_server";

/**
 * Under simulated materialization the watched environments are checked once
 * they load, before the readiness line: every `--watch-env` name must have
 * loaded and watch mode must start, or the server prints
 * PUBLISHER_INIT_FAILED in place of PUBLISHER_READY and exits non-zero.
 */

setDefaultTimeout(150_000);

/** A config whose one environment, `sim`, serves one local package. */
function config(): unknown {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-watch-"));
   cleanups.push(() => fs.rmSync(dir, { recursive: true, force: true }));
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: "p" }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
   );
   return {
      frozenConfig: false,
      environments: [{ name: "sim", packages: [{ name: "p", location: dir }] }],
   };
}

const cleanups: Array<() => void> = [];

describe("simulated materialization's watched environments at startup", () => {
   let server: SpawnedServer | undefined;
   afterEach(async () => {
      await server?.stop();
      server = undefined;
      for (const cleanup of cleanups.splice(0)) cleanup();
   });

   it("refuses readiness when one of several watched names did not load", async () => {
      server = await spawnServer({
         config: config(),
         env: {
            PUBLISHER_MATERIALIZE_SIMULATE: "true",
            PUBLISHER_WATCH_ENVIRONMENTS: "nope,sim",
         },
      });
      expect(await server.waitForExit()).not.toBe(0);
      expect(
         await pollUntil(
            () => server!.stderr().includes("PUBLISHER_INIT_FAILED"),
            10_000,
         ),
      ).toBe(true);
      const stderr = server.stderr();
      expect(stderr).toContain("nope");
      expect(stderr).toContain("did not load");
      expect(stderr).not.toContain("PUBLISHER_READY");
   });

   it("reports ready, watching, when every watched name loaded", async () => {
      server = await spawnServer({
         config: config(),
         env: {
            PUBLISHER_MATERIALIZE_SIMULATE: "true",
            PUBLISHER_WATCH_ENVIRONMENTS: "sim",
         },
      });
      expect(
         await pollUntil(
            () =>
               server!.stderr().includes("PUBLISHER_READY") || server!.exited(),
            120_000,
            100,
         ),
      ).toBe(true);
      expect(server.stderr()).toContain("PUBLISHER_READY");
      expect(server.stderr()).not.toContain("PUBLISHER_INIT_FAILED");
      const status = await fetch(`${server.baseUrl}/api/v0/status`);
      expect(
         ((await status.json()) as { watchedEnvironment?: string })
            .watchedEnvironment,
      ).toBe("sim");
   });
});
