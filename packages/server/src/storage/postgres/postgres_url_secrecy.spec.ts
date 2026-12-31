// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { StorageManager } from "../StorageManager";

// store.postgresUrl carries the database password: it must never reach a log
// line, an error, or what /status and PUBLISHER_INIT_FAILED print. Needs no
// Postgres: the failures here happen before or instead of a connection.
const PASSWORD = "S3cr3tPw0rd";

describe("the store's Postgres URL is never printed", () => {
   const dirs: string[] = [];
   const spies: { mockRestore(): void }[] = [];
   afterEach(() => {
      for (const spy of spies.splice(0)) spy.mockRestore();
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   /** Every logger call, serialized, while `run` runs. */
   async function logged(run: () => Promise<unknown>): Promise<string> {
      const calls: unknown[][] = [];
      for (const level of ["error", "warn", "info", "debug"] as const) {
         const spy = spyOn(logger, level).mockImplementation(
            (...args: unknown[]) => {
               calls.push(args);
               return logger;
            },
         );
         spies.push(spy);
      }
      await run();
      return JSON.stringify(calls, (_key, value: unknown) =>
         value instanceof Error
            ? { message: value.message, stack: value.stack }
            : value,
      );
   }

   function manager(url: string): StorageManager {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "url-secrecy-"));
      dirs.push(dir);
      return new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
         postgresUrl: url,
         catalogPingMs: 100,
      });
   }

   for (const [name, url] of [
      [
         "a database that cannot be reached",
         `postgres://publisher:${PASSWORD}@127.0.0.1:1/store`,
      ],
      [
         "a URL that does not parse",
         `postgres://publisher:${PASSWORD}@127.0.0.1:notaport/store`,
      ],
   ]) {
      it(`neither logs nor throws it for ${name}`, async () => {
         let failure: unknown;
         const logs = await logged(async () => {
            const m = manager(url);
            const opening = m.initialize().catch((e: unknown) => e);
            // A boot that waits for an unreachable database is closed.
            const outcome = await Promise.race([
               opening,
               new Promise((r) => setTimeout(() => r("waiting"), 1_500)),
            ]);
            await m.close().catch(() => undefined);
            failure = outcome === "waiting" ? await opening : outcome;
         });
         expect(logs).not.toContain(PASSWORD);
         const message = failure instanceof Error ? failure.message : "";
         const stack = failure instanceof Error ? (failure.stack ?? "") : "";
         expect(message).not.toContain(PASSWORD);
         expect(stack).not.toContain(PASSWORD);
         // What PUBLISHER_INIT_FAILED and /status's initError carry.
         expect(redactSecrets(message, "operator")).not.toContain(PASSWORD);
      });
   }

   it("redacts it wherever a message quotes it", () => {
      expect(
         redactSecrets(
            `could not open postgres://publisher:${PASSWORD}@db/store`,
            "operator",
         ),
      ).not.toContain(PASSWORD);
   });
});
