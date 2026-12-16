// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { callerVisibleEvent, Environment } from "./environment";
import { packageLoadProblems } from "./environment_store";

/**
 * A load, mount or stale-reload record is read back by /status `loadErrors`,
 * MCP `get_status`, `list_packages` and `get_context` notes. A DuckDB
 * INTERNAL or FATAL error's text, which can quote a value or a server path,
 * is recorded as fixed words wherever it sits in the message: at the top, or
 * wrapped by the compile problem that carried it (#2379). Any other error
 * keeps its text.
 */
const VALUE = "alice@example.com";
const FATAL = `INTERNAL Error: Attempted to compare '${VALUE}'\nThis error signals an assertion failure within DuckDB.`;
const WRAPPED = `Error(s) compiling model:\nm.malloy:3:1: Invalid SQL, ${FATAL.replace("\n", "\n    ")}`;
const CATALOG =
   'Error(s) compiling model:\nm.malloy:3:1: Catalog Error: Table with name "ordrs" does not exist!';

function recorded(event: ReturnType<typeof callerVisibleEvent>): string {
   if (event.type === "reloadFailed") return event.stale.message;
   if (event.type === "recordLoadError" || event.type === "recordMountError")
      return event.message;
   throw new Error(`unexpected ${event.type}`);
}

const EVENTS = (message: string) =>
   [
      { type: "recordLoadError", message },
      { type: "recordMountError", message },
      {
         type: "reloadFailed",
         stale: { message, failedAt: "2026-12-16T00:00:00Z" },
      },
   ] as Parameters<typeof callerVisibleEvent>[0][];

describe("a DuckDB fatal error in a package's load record", () => {
   it("is fixed words on a load, mount and stale-reload record", () => {
      for (const event of EVENTS(FATAL)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).not.toContain("assertion failure");
         expect(message).toStartWith("INTERNAL Error: ");
         expect(message).toContain("text is withheld");
      }
   });

   it("is fixed words when a compile problem wraps it, keeping what precedes it", () => {
      for (const event of EVENTS(WRAPPED)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).toStartWith(
            "Error(s) compiling model:\nm.malloy:3:1: Invalid SQL, INTERNAL Error: ",
         );
      }
   });

   it("withholds only the fatal problem's text, keeping every problem listed after it", () => {
      // As a load of a model with three problems throws it: Malloy indents
      // DuckDB's continuation lines under `Invalid SQL, `.
      const three = [
         "Error(s) compiling model:",
         "FILE: m.malloy",
         `line 1: Invalid SQL, INTERNAL Error: Attempted to compare '${VALUE}'`,
         "    This error signals an assertion failure within DuckDB.",
         '  | source: a is duckdb.sql("select 1 as fatal_marker")',
         "  |              ^",
         'line 2: Invalid SQL, Catalog Error: Table with name "ordrs" does not exist!',
         '  | source: b is duckdb.sql("select 1 as catalog_marker")',
         "  |              ^",
         "line 3: 'revnue' is not defined",
      ].join("\n");
      for (const event of EVENTS(three)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).not.toContain("assertion failure");
         expect(message).toContain(
            "line 1: Invalid SQL, INTERNAL Error: this statement crashed",
         );
         expect(message).toContain(
            '  | source: a is duckdb.sql("select 1 as fatal_marker")',
         );
         expect(message).toContain(
            'line 2: Invalid SQL, Catalog Error: Table with name "ordrs" does not exist!',
         );
         expect(message).toEndWith("line 3: 'revnue' is not defined");
      }
   });

   it("withholds it in an extract finding's message and detail", () => {
      const event = callerVisibleEvent({
         type: "recordLoadError",
         message: "m",
         extractFindings: [
            {
               code: "extract-origin-incompatible",
               modelPath: "m.malloy",
               message: `duckdb could not describe orders_extract: ${FATAL}`,
               detail: `connection: duckdb; error: ${FATAL}`,
            },
         ],
      });
      const json = JSON.stringify(event);
      expect(json).not.toContain(VALUE);
      expect(json).toContain(
         "duckdb could not describe orders_extract: INTERNAL Error: ",
      );
   });

   it("keeps any other error's text, and DuckDB's invalidation answer", () => {
      const invalidated =
         "FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.";
      // A word that only ends in the class name is not DuckDB's text.
      const named =
         'Binder Error: column "NONFATAL Error:" or "x_INTERNAL Error:" or "1FATAL Error:" not found';
      for (const text of [CATALOG, invalidated, named])
         for (const event of EVENTS(text))
            expect(recorded(callerVisibleEvent(event))).toBe(text);
   });

   describe("as /status reads it back", () => {
      let rootDir: string;
      beforeEach(async () => {
         rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-fatal-"));
      });
      afterEach(async () => {
         await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
      });

      it("lists the package with fixed words in its loadErrors entry", async () => {
         const envPath = path.join(rootDir, "env");
         await fs.mkdir(envPath, { recursive: true });
         const env = await Environment.create("e", envPath, []);
         env.setPackageMountError("p", WRAPPED);
         const [entry] = packageLoadProblems("e", env);
         expect(entry.package).toBe("p");
         expect(entry.message).not.toContain(VALUE);
         expect(entry.message).toContain("Invalid SQL, INTERNAL Error: ");
      });
   });
});
